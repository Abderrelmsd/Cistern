using System.Globalization;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace Cistern;

/// <summary>
/// A complete in-process backend: the reference implementation of the query semantics (tokenising like Postgres' <c>simple</c> configuration — lowercase, no stemming)
/// and the default for tests and development. Not for production volumes; nothing survives a restart.
/// </summary>
public sealed partial class InMemorySearchBackend(TimeProvider? time = null) : ISearchBackend
{
    private sealed record Stored(JsonObject Source, DateTimeOffset IndexedAt);

    private readonly Lock _gate = new();
    private readonly Dictionary<(string Tenant, string Collection, string Id), Stored> _docs = [];
    private readonly TimeProvider _time = time ?? TimeProvider.System;

    [GeneratedRegex(@"[\p{L}\p{N}]+")]
    private static partial Regex TokenRx();

    public static IReadOnlyList<string> Analyze(string text) => [.. TokenRx().Matches(text.ToLowerInvariant()).Select(m => m.Value)];

    public Task EnsureCollectionAsync(CollectionDefinition collection, CancellationToken ct = default) => Task.CompletedTask;

    public Task WriteBatchAsync(IReadOnlyList<IndexOperation> ops, IReadOnlyDictionary<string, CollectionDefinition> collections, CancellationToken ct = default)
    {
        foreach (var op in ops)
        {
            var def = collections.TryGetValue(op.Collection, out var c) ? c : throw new UnknownCollectionException(op.Collection);
            SearchValidation.ValidateDocument(op, def);
        }
        lock (_gate)
            foreach (var op in ops)
            {
                var key = (op.TenantId, op.Collection, op.DocumentId);
                if (op.Kind == IndexOpKind.Delete) _docs.Remove(key);
                else _docs[key] = new Stored((JsonObject)op.Source!.DeepClone(), _time.GetUtcNow());
            }
        return Task.CompletedTask;
    }

    public Task<IndexDocument?> GetAsync(string tenantId, string collection, string id, CancellationToken ct = default)
    {
        lock (_gate) return Task.FromResult(_docs.TryGetValue((tenantId, collection, id), out var s) ? new IndexDocument(id, (JsonObject)s.Source.DeepClone()) : null);
    }

    public Task<long> CountAsync(string? tenantId, string collection, CancellationToken ct = default)
    {
        lock (_gate) return Task.FromResult((long)_docs.Count(kv => kv.Key.Collection == collection && (tenantId is null || kv.Key.Tenant == tenantId)));
    }

    public Task<long> DeleteWhereAsync(string? tenantId, string collection, IReadOnlyList<SearchFilter> filters, CollectionDefinition def, CancellationToken ct = default)
    {
        foreach (var f in filters) SearchValidation.ValidateFilter(f, def);
        lock (_gate)
        {
            var victims = _docs.Where(kv => kv.Key.Collection == collection && (tenantId is null || kv.Key.Tenant == tenantId) && filters.All(f => MatchesFilter(kv.Value.Source, f, def))).Select(kv => kv.Key).ToList();
            foreach (var k in victims) _docs.Remove(k);
            return Task.FromResult((long)victims.Count);
        }
    }

    public Task<SearchResponse> SearchAsync(SearchRequest r, CollectionDefinition def, CancellationToken ct = default)
    {
        SearchValidation.Validate(r, def);
        List<(string Id, Stored Doc, double Score)> matches;
        lock (_gate) matches = Match(r, def);

        var sorts = r.Sort.Count > 0 ? r.Sort : [HasTextQuery(r.Query) ? new SortSpec(SortSpec.Score, true) : new SortSpec("_indexed", true)];
        IOrderedEnumerable<(string Id, Stored Doc, double Score)>? ordered = null;
        foreach (var s in sorts)
        {
            Func<(string Id, Stored Doc, double Score), IComparable?> key = m => s.Field switch
            {
                SortSpec.Score => m.Score,
                "_indexed" => m.Doc.IndexedAt,
                _ => SortKey(m.Doc.Source, s.Field, def),
            };
            // missing values sort last in either direction
            ordered = ordered is null ? Order(matches.OrderBy(_ => 0), key, s.Descending) : Order(ordered, key, s.Descending);
        }
        var page = ordered!.ThenBy(m => m.Id, StringComparer.Ordinal).Skip(r.Offset).Take(r.Limit)
            .Select(m => new SearchHit(m.Id, Math.Round(m.Score, 6), (JsonObject)m.Doc.Source.DeepClone())).ToList();
        return Task.FromResult(new SearchResponse(matches.Count, page));
    }

    private static IOrderedEnumerable<T> Order<T>(IEnumerable<T> src, Func<T, IComparable?> key, bool desc)
    {
        var comparer = Comparer<IComparable?>.Create((a, b) => a is null ? (b is null ? 0 : 1) : b is null ? -1 : a.CompareTo(b) * (desc ? -1 : 1));
        // nulls last regardless of direction: the comparer above already puts them last (it flips only real comparisons)
        return src is IOrderedEnumerable<T> o ? o.ThenBy(key, comparer) : src.OrderBy(key, comparer);
    }

    private static IComparable? SortKey(JsonObject src, string field, CollectionDefinition def)
    {
        var d = def.Field(field)!;
        var v = Values(src, field, d.Type).FirstOrDefault();
        return v as IComparable;
    }

    public Task<FacetResponse> FacetsAsync(SearchRequest r, IReadOnlyList<FacetSpec> facets, CollectionDefinition def, CancellationToken ct = default)
    {
        SearchValidation.Validate(r with { Limit = 1, Offset = 0, Sort = [] }, def);
        foreach (var f in facets)
            if (def.Field(f.Field) is not { Type: FieldType.Keyword or FieldType.Boolean }) throw new InvalidQueryException($"Cannot facet on '{f.Field}'; facets need a Keyword or Boolean field.");
        List<(string Id, Stored Doc, double Score)> matches;
        lock (_gate) matches = Match(r, def);

        var result = new Dictionary<string, IReadOnlyList<FacetBucket>>();
        foreach (var f in facets)
        {
            var type = def.Field(f.Field)!.Type;
            result[f.Field] = [.. matches.SelectMany(m => Values(m.Doc.Source, f.Field, type).Select(v => v is bool b ? (b ? "true" : "false") : v.ToString()!).Distinct())
                .GroupBy(v => v).Select(g => new FacetBucket(g.Key, g.Count())).OrderByDescending(b => b.Count).ThenBy(b => b.Value, StringComparer.Ordinal).Take(Math.Clamp(f.Size, 1, 1000))];
        }
        return Task.FromResult(new FacetResponse(result));
    }

    // ---- matching ---------------------------------------------------------------------------------------------

    private List<(string Id, Stored Doc, double Score)> Match(SearchRequest r, CollectionDefinition def)
    {
        var result = new List<(string, Stored, double)>();
        foreach (var (key, doc) in _docs)
        {
            if (key.Tenant != r.TenantId || key.Collection != r.Collection) continue;
            if (!r.Filters.All(f => MatchesFilter(doc.Source, f, def))) continue;
            var text = TextIndex.Build(doc.Source, def);
            var score = 0.0;
            if (r.Query is not null && !Eval(r.Query, text, def, ref score, positive: true)) continue;
            result.Add((key.Id, doc, score));
        }
        return result;
    }

    private static bool HasTextQuery(QueryNode? n) => n switch
    {
        null or MatchAllNode => false,
        AndNode a => a.Children.Any(HasTextQuery),
        OrNode o => o.Children.Any(HasTextQuery),
        NotNode => false,
        _ => true,
    };

    private sealed class TextIndex
    {
        public Dictionary<string, List<string>> Fields { get; } = [];
        public Dictionary<string, TextWeight> Weights { get; } = [];
        public HashSet<string> All { get; } = [];

        public static TextIndex Build(JsonObject src, CollectionDefinition def)
        {
            var t = new TextIndex();
            foreach (var f in def.TextFields)
            {
                var tokens = new List<string>();
                if (src[f.Name] is { } v)
                    foreach (var s in v is JsonArray arr ? arr.Select(x => x?.ToString() ?? "") : [v.ToString()]) tokens.AddRange(Analyze(s));
                t.Fields[f.Name] = tokens; t.Weights[f.Name] = f.Weight; t.All.UnionWith(tokens);
            }
            return t;
        }
    }

    private static double W(TextWeight w) => w switch { TextWeight.A => 1.0, TextWeight.B => 0.4, TextWeight.C => 0.2, _ => 0.1 };

    private static bool Eval(QueryNode n, TextIndex t, CollectionDefinition def, ref double score, bool positive)
    {
        switch (n)
        {
            case MatchAllNode: return true;
            case TermNode term:
            {
                var tokens = Analyze(term.Text);
                if (tokens.Count == 0) return true;                                          // a term with no indexable characters matches everything (like plainto_tsquery)
                var fields = term.Field is null ? t.Fields.Keys.ToList() : [term.Field];
                foreach (var tok in tokens)
                    if (!fields.Any(f => t.Fields.TryGetValue(f, out var l) && (term.Prefix ? l.Any(x => x.StartsWith(tok, StringComparison.Ordinal)) : l.Contains(tok)))) return false;
                if (positive) foreach (var tok in tokens) foreach (var f in fields) if (t.Fields.TryGetValue(f, out var l)) score += W(t.Weights[f]) * (1 + Math.Log(1 + l.Count(x => term.Prefix ? x.StartsWith(tok, StringComparison.Ordinal) : x == tok)));
                return true;
            }
            case PhraseNode phrase:
            {
                var tokens = Analyze(phrase.Text);
                if (tokens.Count == 0) return true;
                var fields = phrase.Field is null ? t.Fields.Keys.ToList() : [phrase.Field];
                var hit = false;
                foreach (var f in fields)
                    if (t.Fields.TryGetValue(f, out var l) && Contains(l, tokens)) { hit = true; if (positive) score += W(t.Weights[f]) * 2; }
                return hit;
            }
            case AndNode a:
            {
                var s = 0.0;
                foreach (var c in a.Children) if (!Eval(c, t, def, ref s, positive)) return false;
                score += s; return true;
            }
            case OrNode o:
            {
                var any = false; var s = 0.0;
                foreach (var c in o.Children) { var cs = 0.0; if (Eval(c, t, def, ref cs, positive)) { any = true; s += cs; } }
                score += s; return any;
            }
            case NotNode nn:
            {
                var ignored = 0.0;
                return !Eval(nn.Child, t, def, ref ignored, positive: false);
            }
            default: return false;
        }
    }

    private static bool Contains(List<string> haystack, IReadOnlyList<string> needle)
    {
        for (var i = 0; i + needle.Count <= haystack.Count; i++)
        {
            var ok = true;
            for (var j = 0; j < needle.Count && ok; j++) ok = haystack[i + j] == needle[j];
            if (ok) return true;
        }
        return false;
    }

    // ---- filters ----------------------------------------------------------------------------------------------

    /// <summary>The comparable values a document holds for a field (arrays flatten).</summary>
    private static IEnumerable<object> Values(JsonObject src, string field, FieldType type)
    {
        if (src[field] is not { } v) yield break;
        foreach (var x in v is JsonArray arr ? (IEnumerable<JsonNode?>)arr : new[] { v })
            if (SearchValidation.Coerce(x, type) is { } c) yield return c;
    }

    private static bool MatchesFilter(JsonObject src, SearchFilter f, CollectionDefinition def)
    {
        var type = def.Field(f.Field)!.Type;
        var have = Values(src, f.Field, type).ToList();
        var want = f.Values.Select(v => SearchValidation.Coerce(v, type)!).ToList();
        return f.Op switch
        {
            FilterOp.Exists => have.Count > 0,
            FilterOp.Eq => have.Any(h => want[0].Equals(h)),
            FilterOp.Ne => !have.Any(h => want[0].Equals(h)),
            FilterOp.In => have.Any(h => want.Any(w => w.Equals(h))),
            FilterOp.Gt => have.Any(h => ((IComparable)h).CompareTo(want[0]) > 0),
            FilterOp.Gte => have.Any(h => ((IComparable)h).CompareTo(want[0]) >= 0),
            FilterOp.Lt => have.Any(h => ((IComparable)h).CompareTo(want[0]) < 0),
            FilterOp.Lte => have.Any(h => ((IComparable)h).CompareTo(want[0]) <= 0),
            _ => false,
        };
    }
}
