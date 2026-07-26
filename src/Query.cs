using System.Text.Json.Nodes;

namespace Cistern;

// ---- the backend-neutral query model. Strata parses its DSL into this; each backend translates it (Postgres → tsquery/SQL, Elasticsearch later → Query DSL). ----

public abstract record QueryNode;
public sealed record MatchAllNode : QueryNode;
/// <param name="Field">Restricts the match to one text field; null = any text field.</param>
public sealed record TermNode(string Text, string? Field = null, bool Prefix = false) : QueryNode;
public sealed record PhraseNode(string Text, string? Field = null) : QueryNode;
public sealed record AndNode(IReadOnlyList<QueryNode> Children) : QueryNode;
public sealed record OrNode(IReadOnlyList<QueryNode> Children) : QueryNode;
public sealed record NotNode(QueryNode Child) : QueryNode;

public enum FilterOp { Eq, Ne, In, Gt, Gte, Lt, Lte, Exists }

/// <summary>An exact-value condition on a Keyword/Number/Date/Boolean field. <c>Exists</c> takes no values; <c>In</c> takes any number; the rest take one.</summary>
public sealed record SearchFilter(string Field, FilterOp Op, IReadOnlyList<JsonNode?> Values)
{
    public static SearchFilter Eq(string field, JsonNode? v) => new(field, FilterOp.Eq, [v]);
    public static SearchFilter Ne(string field, JsonNode? v) => new(field, FilterOp.Ne, [v]);
    public static SearchFilter In(string field, params JsonNode?[] v) => new(field, FilterOp.In, v);
    public static SearchFilter Gt(string field, JsonNode? v) => new(field, FilterOp.Gt, [v]);
    public static SearchFilter Gte(string field, JsonNode? v) => new(field, FilterOp.Gte, [v]);
    public static SearchFilter Lt(string field, JsonNode? v) => new(field, FilterOp.Lt, [v]);
    public static SearchFilter Lte(string field, JsonNode? v) => new(field, FilterOp.Lte, [v]);
    public static SearchFilter Exists(string field) => new(field, FilterOp.Exists, []);
}

/// <param name="Field"><c>_score</c> for relevance, or a Keyword/Number/Date field.</param>
public sealed record SortSpec(string Field, bool Descending = false)
{
    public const string Score = "_score";
}

public sealed record SearchRequest(string TenantId, string Collection)
{
    public QueryNode? Query { get; init; }
    public IReadOnlyList<SearchFilter> Filters { get; init; } = [];
    /// <summary>Default: relevance (when there is a text query), else newest-indexed first. Ties always break by document id, so pages are stable.</summary>
    public IReadOnlyList<SortSpec> Sort { get; init; } = [];
    public int Offset { get; init; }
    public int Limit { get; init; } = 20;
}

public sealed record SearchHit(string Id, double Score, JsonObject Source);

public sealed record SearchResponse(long Total, IReadOnlyList<SearchHit> Hits);

public sealed record FacetSpec(string Field, int Size = 10);
public sealed record FacetBucket(string Value, long Count);
public sealed record FacetResponse(IReadOnlyDictionary<string, IReadOnlyList<FacetBucket>> Facets);
