using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Npgsql;
using NpgsqlTypes;
using Bedrock;

namespace Cistern;

/// <summary>
/// Postgres full-text search: one table (<c>cistern_documents</c>) holding each document as <c>jsonb</c> plus a weighted <c>tsvector</c> (GIN-indexed).
/// Tenant isolation is two layers: every statement filters <c>tenant_id</c>, and RLS (Bedrock's policy on <c>app.tenant_id</c>, set per transaction from the
/// explicit tenant argument) makes a missing filter fail closed. Cross-tenant calls (a null tenant) need <see cref="PostgresBackendOptions.SystemDataSource"/> — a role that bypasses RLS.
/// </summary>
public sealed class PostgresSearchBackend(NpgsqlDataSource dataSource, PostgresBackendOptions? options = null, TimeProvider? time = null) : ISearchBackend
{
    public const string Table = "cistern_documents";

    public const string CreateSql = $"""
        CREATE TABLE IF NOT EXISTS {Table} (
          tenant_id  text        NOT NULL,
          collection text        NOT NULL,
          doc_id     text        NOT NULL,
          doc        jsonb       NOT NULL,
          tsv        tsvector    NOT NULL,
          indexed_at timestamptz NOT NULL,
          PRIMARY KEY (tenant_id, collection, doc_id)
        );
        CREATE INDEX IF NOT EXISTS ix_cistern_tsv ON {Table} USING GIN (tsv);
        CREATE INDEX IF NOT EXISTS ix_cistern_doc ON {Table} USING GIN (doc jsonb_path_ops);
        CREATE INDEX IF NOT EXISTS ix_cistern_recent ON {Table} (tenant_id, collection, indexed_at DESC);
        """;

    private readonly PostgresBackendOptions _o = options ?? new();
    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private NpgsqlDataSource SystemSource => _o.SystemDataSource ?? dataSource;

    /// <summary>Creates the table and indexes and (unless disabled) enables row-level security.</summary>
    public async Task EnsureSchemaAsync(CancellationToken ct = default)
    {
        var sql = CreateSql + (_o.EnableRls ? "\n" + BedrockMigrationExtensions.EnableTenantRlsSql(Table) : "");
        await using var cmd = dataSource.CreateCommand(sql);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public Task EnsureCollectionAsync(CollectionDefinition collection, CancellationToken ct = default) => Task.CompletedTask;   // one shared table; nothing per collection

    // ---- connections ---------------------------------------------------------------------------------------

    private async Task<(NpgsqlConnection Conn, NpgsqlTransaction Tx)> BeginAsync(string? tenantId, CancellationToken ct)
    {
        var conn = await (tenantId is null ? SystemSource : dataSource).OpenConnectionAsync(ct);
        try
        {
            var tx = await conn.BeginTransactionAsync(ct);
            await using var cmd = new NpgsqlCommand("SELECT set_config('TimeZone', 'UTC', true), CASE WHEN @t::text IS NULL THEN NULL ELSE set_config(@setting, @t, true) END", conn, tx);
            cmd.Parameters.Add(new NpgsqlParameter("t", NpgsqlDbType.Text) { Value = (object?)tenantId ?? DBNull.Value });
            cmd.Parameters.AddWithValue("setting", RlsConvention.DefaultSetting);
            await cmd.ExecuteNonQueryAsync(ct);
            return (conn, tx);
        }
        catch { await conn.DisposeAsync(); throw; }
    }

    // ---- writes ---------------------------------------------------------------------------------------------

    public async Task WriteBatchAsync(IReadOnlyList<IndexOperation> ops, IReadOnlyDictionary<string, CollectionDefinition> collections, CancellationToken ct = default)
    {
        foreach (var op in ops)
            SearchValidation.ValidateDocument(op, collections.TryGetValue(op.Collection, out var c) ? c : throw new UnknownCollectionException(op.Collection));

        var now = _time.GetUtcNow();
        foreach (var tenant in ops.GroupBy(o => o.TenantId))
        {
            var (conn, tx) = await BeginAsync(tenant.Key, ct);
            await using (conn) await using (tx)
            {
                await using var batch = new NpgsqlBatch(conn, tx);
                foreach (var op in tenant)
                {
                    if (op.Kind == IndexOpKind.Delete)
                    {
                        var del = new NpgsqlBatchCommand($"DELETE FROM {Table} WHERE tenant_id = $1 AND collection = $2 AND doc_id = $3");
                        del.Parameters.Add(new NpgsqlParameter { Value = op.TenantId }); del.Parameters.Add(new NpgsqlParameter { Value = op.Collection }); del.Parameters.Add(new NpgsqlParameter { Value = op.DocumentId });
                        batch.BatchCommands.Add(del);
                        continue;
                    }
                    var def = collections[op.Collection];
                    var (tsvExpr, texts) = TsvExpression(def, op.Source!, firstParam: 6);
                    var up = new NpgsqlBatchCommand($"""
                        INSERT INTO {Table} (tenant_id, collection, doc_id, doc, tsv, indexed_at) VALUES ($1, $2, $3, $4, {tsvExpr}, $5)
                        ON CONFLICT (tenant_id, collection, doc_id) DO UPDATE SET doc = EXCLUDED.doc, tsv = EXCLUDED.tsv, indexed_at = EXCLUDED.indexed_at
                        """);
                    up.Parameters.Add(new NpgsqlParameter { Value = op.TenantId }); up.Parameters.Add(new NpgsqlParameter { Value = op.Collection }); up.Parameters.Add(new NpgsqlParameter { Value = op.DocumentId });
                    up.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = op.Source!.ToJsonString() });
                    up.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = now.UtcDateTime });
                    foreach (var t in texts) up.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = t });
                    batch.BatchCommands.Add(up);
                }
                await batch.ExecuteNonQueryAsync(ct);
                await tx.CommitAsync(ct);
            }
        }
    }

    /// <summary>The weighted tsvector expression for a document: one <c>setweight(to_tsvector(cfg, $n), 'X')</c> per text field, joined with <c>||</c>.</summary>
    private static (string Expr, List<string> Texts) TsvExpression(CollectionDefinition def, JsonObject source, int firstParam)
    {
        var parts = new List<string>(); var texts = new List<string>();
        foreach (var f in def.TextFields)
        {
            var text = source[f.Name] switch
            {
                null => "",
                JsonArray arr => string.Join(' ', arr.Select(x => x?.ToString() ?? "")),
                { } v => v.ToString(),
            };
            if (text.Length > SearchValidation.MaxTextChars) text = text[..SearchValidation.MaxTextChars];
            parts.Add($"setweight(to_tsvector('{def.Language}'::regconfig, ${firstParam + texts.Count}::text), '{f.Weight}')");
            texts.Add(text);
        }
        return (parts.Count == 0 ? "''::tsvector" : string.Join(" || ", parts), texts);
    }

    // ---- reads ----------------------------------------------------------------------------------------------

    /// <summary>Accumulates the parameters of one statement (named <c>@pN</c>).</summary>
    private sealed class Sql
    {
        public readonly List<NpgsqlParameter> Parameters = [];
        public readonly List<string> RankQueries = [];
        public string P(object value, NpgsqlDbType? type = null)
        {
            var name = "p" + Parameters.Count;
            Parameters.Add(type is { } t ? new NpgsqlParameter(name, t) { Value = value } : new NpgsqlParameter(name, value));
            return "@" + name;
        }
    }

    private static string Where(SearchRequest r, CollectionDefinition def, Sql sql, bool includeTenant = true)
    {
        var parts = new List<string>();
        if (includeTenant) parts.Add($"tenant_id = {sql.P(r.TenantId)}");
        parts.Add($"collection = {sql.P(r.Collection)}");
        foreach (var f in r.Filters) parts.Add(FilterSql(f, def, sql));
        if (r.Query is not null and not MatchAllNode) parts.Add(NodeSql(r.Query, def, sql, positive: true));
        return string.Join(" AND ", parts);
    }

    private static string Field(string name, Sql sql) => $"(doc -> {sql.P(name)}::text)";

    private static string FilterSql(SearchFilter f, CollectionDefinition def, Sql sql)
    {
        var type = def.Field(f.Field)!.Type;
        var col = Field(f.Field, sql);
        if (f.Op == FilterOp.Exists) return $"({col} IS NOT NULL AND jsonb_typeof({col}) <> 'null')";

        var vals = f.Values.Select(v => SearchValidation.Coerce(v, type)!).ToList();
        if (type == FieldType.Keyword)
        {
            return f.Op switch
            {
                FilterOp.Eq => $"COALESCE(jsonb_exists({col}, {sql.P(vals[0])}::text), false)",
                FilterOp.Ne => $"NOT COALESCE(jsonb_exists({col}, {sql.P(vals[0])}::text), false)",
                FilterOp.In => $"COALESCE(jsonb_exists_any({col}, {sql.P(vals.Select(v => (string)v).ToArray(), NpgsqlDbType.Array | NpgsqlDbType.Text)}::text[]), false)",
                _ => RangeSql($"({col} #>> '{{}}')", vals[0], f.Op, sql),                       // string ranges compare ordinally-by-collation; rarely used
            };
        }
        var (castExpr, npg) = type switch
        {
            FieldType.Number => ($"(({col} #>> '{{}}')::double precision)", NpgsqlDbType.Double),
            FieldType.Date => ($"(({col} #>> '{{}}')::timestamptz)", NpgsqlDbType.TimestampTz),
            _ => ($"(({col} #>> '{{}}')::boolean)", NpgsqlDbType.Boolean),
        };
        object Norm(object v) => v is DateTimeOffset d ? d.UtcDateTime : v;
        return f.Op switch
        {
            FilterOp.Eq => $"({castExpr} = {sql.P(Norm(vals[0]), npg)})",
            FilterOp.Ne => $"({castExpr} IS DISTINCT FROM {sql.P(Norm(vals[0]), npg)})",
            FilterOp.In => $"({castExpr} = ANY({sql.P(InArray(vals, type), NpgsqlDbType.Array | npg)}))",
            _ => RangeSql(castExpr, Norm(vals[0]), f.Op, sql, npg),
        };
    }

    private static Array InArray(List<object> vals, FieldType type) => type switch
    {
        FieldType.Number => vals.Select(v => (double)v).ToArray(),
        FieldType.Date => vals.Select(v => ((DateTimeOffset)v).UtcDateTime).ToArray(),
        _ => vals.Select(v => (bool)v).ToArray(),
    };

    private static string RangeSql(string expr, object v, FilterOp op, Sql sql, NpgsqlDbType? type = null)
    {
        var symbol = op switch { FilterOp.Gt => ">", FilterOp.Gte => ">=", FilterOp.Lt => "<", _ => "<=" };
        return $"({expr} {symbol} {sql.P(v, type)})";
    }

    private static string TsQuery(TermNode t, CollectionDefinition def, Sql sql)
    {
        var tokens = InMemorySearchBackend.Analyze(t.Text);
        return t.Prefix
            ? $"to_tsquery('{def.Language}'::regconfig, {sql.P(string.Join(" & ", tokens.Select(x => x + ":*")))})"
            : $"plainto_tsquery('{def.Language}'::regconfig, {sql.P(string.Join(' ', tokens))})";
    }

    private static string NodeSql(QueryNode n, CollectionDefinition def, Sql sql, bool positive)
    {
        switch (n)
        {
            case MatchAllNode: return "TRUE";
            case TermNode t:
            {
                if (InMemorySearchBackend.Analyze(t.Text).Count == 0) return "TRUE";
                var q = TsQuery(t, def, sql);
                if (positive) sql.RankQueries.Add(q);
                return t.Field is null ? $"(tsv @@ {q})" : $"({FieldTsv(t.Field, def, sql)} @@ {q})";
            }
            case PhraseNode p:
            {
                var tokens = InMemorySearchBackend.Analyze(p.Text);
                if (tokens.Count == 0) return "TRUE";
                var q = $"phraseto_tsquery('{def.Language}'::regconfig, {sql.P(string.Join(' ', tokens))})";
                if (positive) sql.RankQueries.Add(q);
                return p.Field is null ? $"(tsv @@ {q})" : $"({FieldTsv(p.Field, def, sql)} @@ {q})";
            }
            case AndNode a: return a.Children.Count == 0 ? "TRUE" : "(" + string.Join(" AND ", a.Children.Select(c => NodeSql(c, def, sql, positive))) + ")";
            case OrNode o: return o.Children.Count == 0 ? "TRUE" : "(" + string.Join(" OR ", o.Children.Select(c => NodeSql(c, def, sql, positive))) + ")";
            case NotNode nn: return $"(NOT {NodeSql(nn.Child, def, sql, positive: false)})";
            default: throw new InvalidQueryException($"Unsupported query node {n.GetType().Name}.");
        }
    }

    /// <summary>The tsvector of a single field, computed row-wise (arrays of strings are joined).</summary>
    private static string FieldTsv(string field, CollectionDefinition def, Sql sql)
    {
        var col = Field(field, sql);
        return $"to_tsvector('{def.Language}'::regconfig, COALESCE(CASE WHEN jsonb_typeof({col}) = 'array' THEN (SELECT string_agg(e, ' ') FROM jsonb_array_elements_text({col}) AS e) ELSE {col} #>> '{{}}' END, ''))";
    }

    private static string SortExpr(SortSpec s, CollectionDefinition def, Sql sql, string rankExpr)
    {
        if (s.Field == SortSpec.Score) return rankExpr;
        if (s.Field == "_indexed") return "indexed_at";
        var col = Field(s.Field, sql);
        return def.Field(s.Field)!.Type switch
        {
            FieldType.Number => $"(({col} #>> '{{}}')::double precision)",
            FieldType.Date => $"(({col} #>> '{{}}')::timestamptz)",
            FieldType.Boolean => $"(({col} #>> '{{}}')::boolean)",
            _ => $"({col} #>> '{{}}')",
        };
    }

    private static bool HasText(QueryNode? n) => n switch { null or MatchAllNode => false, AndNode a => a.Children.Any(HasText), OrNode o => o.Children.Any(HasText), NotNode => false, _ => true };

    public async Task<SearchResponse> SearchAsync(SearchRequest r, CollectionDefinition def, CancellationToken ct = default)
    {
        SearchValidation.Validate(r, def);
        var sql = new Sql();
        var where = Where(r, def, sql);
        var rank = sql.RankQueries.Count > 0 ? $"ts_rank(tsv, {string.Join(" || ", sql.RankQueries)})::double precision" : "0::double precision";

        var sorts = r.Sort.Count > 0 ? r.Sort : [HasText(r.Query) ? new SortSpec(SortSpec.Score, true) : new SortSpec("_indexed", true)];
        var order = string.Join(", ", sorts.Select(s => $"{SortExpr(s, def, sql, rank)} {(s.Descending ? "DESC" : "ASC")} NULLS LAST")) + ", doc_id ASC";

        var text = $"SELECT doc_id, doc::text, {rank} AS score, count(*) OVER() AS total FROM {Table} WHERE {where} ORDER BY {order} OFFSET {r.Offset} LIMIT {r.Limit}";
        var (conn, tx) = await BeginAsync(r.TenantId, ct);
        await using (conn) await using (tx)
        {
            var hits = new List<SearchHit>(); long total = 0;
            await using (var cmd = new NpgsqlCommand(text, conn, tx))
            {
                cmd.Parameters.AddRange(sql.Parameters.ToArray());
                await using var rd = await cmd.ExecuteReaderAsync(ct);
                while (await rd.ReadAsync(ct))
                {
                    hits.Add(new SearchHit(rd.GetString(0), Math.Round(rd.GetDouble(2), 6), (JsonObject)JsonNode.Parse(rd.GetString(1))!));
                    total = rd.GetInt64(3);
                }
            }
            if (hits.Count == 0 && r.Offset > 0)                     // paged past the end: the window count is gone with the rows
            {
                var csql = new Sql();
                await using var count = new NpgsqlCommand($"SELECT count(*) FROM {Table} WHERE {Where(r, def, csql)}", conn, tx);
                count.Parameters.AddRange(csql.Parameters.ToArray());
                total = (long)(await count.ExecuteScalarAsync(ct))!;
            }
            return new SearchResponse(total, hits);
        }
    }

    public async Task<FacetResponse> FacetsAsync(SearchRequest r, IReadOnlyList<FacetSpec> facets, CollectionDefinition def, CancellationToken ct = default)
    {
        SearchValidation.Validate(r with { Limit = 1, Offset = 0, Sort = [] }, def);
        foreach (var f in facets)
            if (def.Field(f.Field) is not { Type: FieldType.Keyword or FieldType.Boolean }) throw new InvalidQueryException($"Cannot facet on '{f.Field}'; facets need a Keyword or Boolean field.");

        var result = new Dictionary<string, IReadOnlyList<FacetBucket>>();
        var (conn, tx) = await BeginAsync(r.TenantId, ct);
        await using (conn) await using (tx)
            foreach (var f in facets)
            {
                var sql = new Sql();
                var col = Field(f.Field, sql);
                var where = Where(r, def, sql);
                var text = $"""
                    SELECT v, count(*) FROM (
                      SELECT DISTINCT doc_id, e AS v FROM {Table}
                      CROSS JOIN LATERAL jsonb_array_elements_text(CASE WHEN jsonb_typeof({col}) = 'array' THEN {col}
                                                                        WHEN {col} IS NULL OR jsonb_typeof({col}) = 'null' THEN '[]'::jsonb
                                                                        ELSE jsonb_build_array({col}) END) AS t(e)
                      WHERE {where}) x
                    GROUP BY v ORDER BY count(*) DESC, v ASC LIMIT {Math.Clamp(f.Size, 1, 1000)}
                    """;
                await using var cmd = new NpgsqlCommand(text, conn, tx);
                cmd.Parameters.AddRange(sql.Parameters.ToArray());
                var buckets = new List<FacetBucket>();
                await using var rd = await cmd.ExecuteReaderAsync(ct);
                while (await rd.ReadAsync(ct)) buckets.Add(new FacetBucket(rd.GetString(0), rd.GetInt64(1)));
                result[f.Field] = buckets;
            }
        return new FacetResponse(result);
    }

    public async Task<IndexDocument?> GetAsync(string tenantId, string collection, string id, CancellationToken ct = default)
    {
        var (conn, tx) = await BeginAsync(tenantId, ct);
        await using (conn) await using (tx)
        {
            await using var cmd = new NpgsqlCommand($"SELECT doc::text FROM {Table} WHERE tenant_id = @t AND collection = @c AND doc_id = @i", conn, tx);
            cmd.Parameters.AddWithValue("t", tenantId); cmd.Parameters.AddWithValue("c", collection); cmd.Parameters.AddWithValue("i", id);
            return await cmd.ExecuteScalarAsync(ct) is string json ? new IndexDocument(id, (JsonObject)JsonNode.Parse(json)!) : null;
        }
    }

    public async Task<long> CountAsync(string? tenantId, string collection, CancellationToken ct = default)
    {
        var (conn, tx) = await BeginAsync(tenantId, ct);
        await using (conn) await using (tx)
        {
            await using var cmd = new NpgsqlCommand($"SELECT count(*) FROM {Table} WHERE collection = @c AND (@t::text IS NULL OR tenant_id = @t)", conn, tx);
            cmd.Parameters.AddWithValue("c", collection);
            cmd.Parameters.Add(new NpgsqlParameter("t", NpgsqlDbType.Text) { Value = (object?)tenantId ?? DBNull.Value });
            return (long)(await cmd.ExecuteScalarAsync(ct))!;
        }
    }

    public async Task<long> DeleteWhereAsync(string? tenantId, string collection, IReadOnlyList<SearchFilter> filters, CollectionDefinition def, CancellationToken ct = default)
    {
        foreach (var f in filters) SearchValidation.ValidateFilter(f, def);
        var sql = new Sql();
        var parts = new List<string> { $"collection = {sql.P(collection)}" };
        if (tenantId is not null) parts.Add($"tenant_id = {sql.P(tenantId)}");
        parts.AddRange(filters.Select(f => FilterSql(f, def, sql)));

        var (conn, tx) = await BeginAsync(tenantId, ct);
        await using (conn) await using (tx)
        {
            await using var cmd = new NpgsqlCommand($"DELETE FROM {Table} WHERE {string.Join(" AND ", parts)}", conn, tx);
            cmd.Parameters.AddRange(sql.Parameters.ToArray());
            var n = await cmd.ExecuteNonQueryAsync(ct);
            await tx.CommitAsync(ct);
            return n;
        }
    }
}

public sealed class PostgresBackendOptions
{
    /// <summary>Turn on Bedrock's tenant RLS policy for the table (recommended). The application role must not bypass RLS.</summary>
    public bool EnableRls { get; set; } = true;
    /// <summary>A data source whose role bypasses RLS, for cross-tenant maintenance (null-tenant deletes and counts). Without it those calls only see rows the app role can.</summary>
    public NpgsqlDataSource? SystemDataSource { get; set; }
}
