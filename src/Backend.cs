namespace Cistern;

/// <summary>
/// The backing-store contract shared by Cistern (writes) and Strata/Compass (reads). Postgres full-text search is the v1 implementation; an Elasticsearch/OpenSearch
/// adapter can replace it without changing Strata's or any consumer's API. Every operation is scoped to an explicit tenant (a null tenant is a cross-tenant,
/// ops-only call available on <see cref="DeleteWhereAsync"/> and <see cref="CountAsync"/>).
/// </summary>
public interface ISearchBackend
{
    /// <summary>Creates whatever the store needs for the collection (idempotent).</summary>
    Task EnsureCollectionAsync(CollectionDefinition collection, CancellationToken cancellationToken = default);

    /// <summary>Applies the operations atomically per tenant. Upserts replace the whole document.</summary>
    Task WriteBatchAsync(IReadOnlyList<IndexOperation> operations, IReadOnlyDictionary<string, CollectionDefinition> collections, CancellationToken cancellationToken = default);

    Task<SearchResponse> SearchAsync(SearchRequest request, CollectionDefinition collection, CancellationToken cancellationToken = default);

    /// <summary>Value counts for Keyword/Boolean fields over the documents matching the request's query and filters (paging and sort ignored).</summary>
    Task<FacetResponse> FacetsAsync(SearchRequest request, IReadOnlyList<FacetSpec> facets, CollectionDefinition collection, CancellationToken cancellationToken = default);

    Task<IndexDocument?> GetAsync(string tenantId, string collection, string id, CancellationToken cancellationToken = default);

    Task<long> CountAsync(string? tenantId, string collection, CancellationToken cancellationToken = default);

    /// <summary>Hard-deletes documents matching the filters (retention/erasure). <paramref name="tenantId"/> null = every tenant (ops only). Returns how many.</summary>
    Task<long> DeleteWhereAsync(string? tenantId, string collection, IReadOnlyList<SearchFilter> filters, CollectionDefinition definition, CancellationToken cancellationToken = default);
}
