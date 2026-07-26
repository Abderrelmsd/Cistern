using System.Text.Json.Nodes;
using Npgsql;
using Testcontainers.PostgreSql;

namespace Cistern.Tests;

public sealed class FakeTime(DateTimeOffset now) : TimeProvider
{
    public DateTimeOffset Now { get; set; } = now;
    public override DateTimeOffset GetUtcNow() => Now;
    public void Advance(TimeSpan by) => Now += by;
}

public static class Shop
{
    public static readonly CollectionDefinition Products = new("products",
    [
        new FieldDefinition("title", FieldType.Text) { Weight = TextWeight.A },
        new FieldDefinition("description", FieldType.Text) { Weight = TextWeight.C },
        new FieldDefinition("tags", FieldType.Keyword),
        new FieldDefinition("status", FieldType.Keyword),
        new FieldDefinition("price", FieldType.Number),
        new FieldDefinition("created", FieldType.Date),
        new FieldDefinition("active", FieldType.Boolean),
    ]);

    public static readonly IReadOnlyDictionary<string, CollectionDefinition> All = new Dictionary<string, CollectionDefinition> { ["products"] = Products };

    public static IndexDocument Doc(string id, string title, string? description = null, string[]? tags = null, string? status = null, double? price = null, string? created = null, bool? active = null)
    {
        var o = new JsonObject { ["title"] = title };
        if (description is not null) o["description"] = description;
        if (tags is not null) o["tags"] = new JsonArray(tags.Select(t => (JsonNode?)t).ToArray());
        if (status is not null) o["status"] = status;
        if (price is not null) o["price"] = price;
        if (created is not null) o["created"] = created;
        if (active is not null) o["active"] = active;
        return new IndexDocument(id, o);
    }
}

/// <summary>The behaviour every backend must have. Run against the in-memory reference implementation and (with Docker) Postgres.</summary>
public abstract class SearchBackendContract
{
    protected abstract Task<(ISearchBackend Backend, FakeTime Time)?> CreateAsync();

    private static readonly DateTimeOffset T0 = new(2026, 3, 1, 12, 0, 0, TimeSpan.Zero);

    private async Task<(ISearchBackend B, string Tenant, FakeTime Time)> Setup(params IndexDocument[] docs)
    {
        var made = await CreateAsync();
        Assert.SkipWhen(made is null, "Docker/Postgres unavailable");
        var (b, time) = made!.Value;
        var tenant = "t-" + Guid.NewGuid().ToString("N")[..10];
        foreach (var d in docs) { await b.WriteBatchAsync([IndexOperation.Upsert(tenant, "products", d)], Shop.All); time.Advance(TimeSpan.FromMinutes(1)); }
        return (b, tenant, time);
    }

    private static SearchRequest Req(string tenant, QueryNode? q = null, params SearchFilter[] filters) => new(tenant, "products") { Query = q, Filters = filters };
    private static async Task<string[]> Ids(ISearchBackend b, SearchRequest r) => (await b.SearchAsync(r, Shop.Products)).Hits.Select(h => h.Id).ToArray();
    private static async Task<string[]> SortedIds(ISearchBackend b, SearchRequest r) => [.. (await Ids(b, r)).Order()];

    [Fact]
    public async Task Documents_round_trip_and_upserts_replace_and_deletes_remove()
    {
        var (b, t, _) = await Setup(Shop.Doc("1", "Red shoes", price: 10));
        Assert.Equal("Red shoes", (string)(await b.GetAsync(t, "products", "1"))!.Fields["title"]!);
        await b.WriteBatchAsync([IndexOperation.Upsert(t, "products", Shop.Doc("1", "Blue shoes", price: 12))], Shop.All);
        Assert.Equal(["1"], await Ids(b, Req(t, new TermNode("blue"))));
        Assert.Empty(await Ids(b, Req(t, new TermNode("red"))));                          // the old text is gone
        Assert.Equal(1, await b.CountAsync(t, "products"));
        await b.WriteBatchAsync([IndexOperation.Delete(t, "products", "1"), IndexOperation.Delete(t, "products", "never-existed")], Shop.All);
        Assert.Null(await b.GetAsync(t, "products", "1"));
        Assert.Equal(0, await b.CountAsync(t, "products"));
    }

    [Fact]
    public async Task Text_queries_support_terms_phrases_prefixes_boolean_logic_and_field_scoping()
    {
        var (b, t, _) = await Setup(
            Shop.Doc("a", "Red running shoes", "Light and fast"),
            Shop.Doc("b", "Blue running jacket", "Warm winter red trim"),
            Shop.Doc("c", "Green hiking boots", "Sturdy leather boots for hiking"));

        Assert.Equal(["a", "b"], await SortedIds(b, Req(t, new TermNode("RUNNING"))));                               // case-insensitive
        Assert.Equal(["a"], await SortedIds(b, Req(t, new AndNode([new TermNode("red"), new TermNode("shoes")]))));
        Assert.Equal(["a", "b"], await SortedIds(b, Req(t, new TermNode("red"))));                                    // any field: title of a, description of b
        Assert.Equal(["a"], await SortedIds(b, Req(t, new TermNode("red", "title"))));                                // scoped to title
        Assert.Equal(["b"], await SortedIds(b, Req(t, new TermNode("red", "description"))));
        Assert.Equal(["a"], await SortedIds(b, Req(t, new PhraseNode("running shoes"))));
        Assert.Empty(await Ids(b, Req(t, new PhraseNode("shoes running"))));
        Assert.Equal(["c"], await SortedIds(b, Req(t, new TermNode("hik", Prefix: true))));
        Assert.Equal(["a", "c"], await SortedIds(b, Req(t, new OrNode([new TermNode("shoes"), new TermNode("boots")]))));
        Assert.Equal(["b"], await SortedIds(b, Req(t, new AndNode([new TermNode("running"), new NotNode(new TermNode("shoes"))]))));
        Assert.Equal(["a", "b", "c"], await SortedIds(b, Req(t, new MatchAllNode())));
        Assert.Equal(["a", "b", "c"], await SortedIds(b, Req(t)));
        Assert.Empty(await Ids(b, Req(t, new TermNode("nonexistent"))));
    }

    [Fact]
    public async Task Matches_in_heavier_fields_rank_higher_and_relevance_is_the_default_order()
    {
        var (b, t, _) = await Setup(
            Shop.Doc("desc-only", "Something else", "A wonderful lamp for reading"),
            Shop.Doc("title-hit", "Lamp", "Simple"),
            Shop.Doc("neither", "Chair", "Wooden"));
        var hits = (await b.SearchAsync(Req(t, new TermNode("lamp")), Shop.Products)).Hits;
        Assert.Equal(["title-hit", "desc-only"], hits.Select(h => h.Id));
        Assert.True(hits[0].Score > hits[1].Score && hits[1].Score > 0);
    }

    [Fact]
    public async Task Filters_work_on_keywords_arrays_numbers_dates_and_booleans()
    {
        var (b, t, _) = await Setup(
            Shop.Doc("1", "One", tags: ["sale", "new"], status: "open", price: 10, created: "2026-01-10T00:00:00Z", active: true),
            Shop.Doc("2", "Two", tags: ["sale"], status: "closed", price: 20, created: "2026-02-10T00:00:00Z", active: false),
            Shop.Doc("3", "Three", tags: ["new"], status: "open", price: 30, created: "2026-03-10T00:00:00Z"),
            Shop.Doc("4", "Four"));

        async Task<string[]> F(params SearchFilter[] f) => await SortedIds(b, Req(t, null, f));
        Assert.Equal(["1", "3"], await F(SearchFilter.Eq("status", "open")));
        Assert.Equal(["1", "2"], await F(SearchFilter.Eq("tags", "sale")));                                            // array membership
        Assert.Equal(["1", "2", "3"], await F(SearchFilter.In("tags", "sale", "new")));
        Assert.Equal(["2", "4"], await F(SearchFilter.Ne("status", "open")));                                         // missing counts as "not open"
        Assert.Equal(["2", "3"], await F(SearchFilter.Gt("price", 10)));
        Assert.Equal(["1", "2"], await F(SearchFilter.Lte("price", 20)));
        Assert.Equal(["2", "3"], await F(SearchFilter.Gte("created", "2026-02-01T00:00:00Z")));
        Assert.Equal(["1"], await F(SearchFilter.Lt("created", "2026-02-01T00:00:00Z")));
        Assert.Equal(["1"], await F(SearchFilter.Eq("active", true)));
        Assert.Equal(["1", "2"], await F(SearchFilter.Exists("active")));
        Assert.Equal(["3"], await F(SearchFilter.Eq("status", "open"), SearchFilter.Gt("price", 10)));                 // filters AND together
        Assert.Equal(["1", "3"], await SortedIds(b, Req(t, new TermNode("t", Prefix: true) is var q ? new OrNode([new TermNode("one"), new TermNode("thr", Prefix: true)]) : q, SearchFilter.Eq("status", "open"))));   // text query and filters combine
    }

    [Fact]
    public async Task Results_sort_by_fields_missing_values_last_paginate_stably_and_report_the_total()
    {
        var (b, t, _) = await Setup(
            Shop.Doc("a", "Item", price: 30), Shop.Doc("b", "Item", price: 10), Shop.Doc("c", "Item", price: 20), Shop.Doc("d", "Item"), Shop.Doc("e", "Item", price: 20));

        async Task<string[]> Sorted(bool desc) => await Ids(b, Req(t) with { Sort = [new SortSpec("price", desc)] });
        Assert.Equal(["b", "c", "e", "a", "d"], await Sorted(false));                    // ties by id, missing last
        Assert.Equal(["a", "c", "e", "b", "d"], await Sorted(true));                     // missing last in descending order too

        var page1 = await b.SearchAsync(Req(t) with { Sort = [new SortSpec("price")], Limit = 2 }, Shop.Products);
        var page2 = await b.SearchAsync(Req(t) with { Sort = [new SortSpec("price")], Limit = 2, Offset = 2 }, Shop.Products);
        var past = await b.SearchAsync(Req(t) with { Sort = [new SortSpec("price")], Limit = 2, Offset = 10 }, Shop.Products);
        Assert.Equal(["b", "c"], page1.Hits.Select(h => h.Id)); Assert.Equal(["e", "a"], page2.Hits.Select(h => h.Id));
        Assert.All(new[] { page1, page2, past }, r => Assert.Equal(5, r.Total));
        Assert.Empty(past.Hits);

        Assert.Equal(["e", "d", "c", "b", "a"], await Ids(b, Req(t)));                    // no query: newest indexed first
    }

    [Fact]
    public async Task Tenants_are_isolated_even_with_identical_ids()
    {
        var made = await CreateAsync(); Assert.SkipWhen(made is null, "Docker/Postgres unavailable");
        var (b, _) = made!.Value;
        var (t1, t2) = ("t-" + Guid.NewGuid().ToString("N")[..8], "t-" + Guid.NewGuid().ToString("N")[..8]);
        await b.WriteBatchAsync([IndexOperation.Upsert(t1, "products", Shop.Doc("1", "Secret alpha", status: "open")), IndexOperation.Upsert(t2, "products", Shop.Doc("1", "Public beta", status: "open"))], Shop.All);

        Assert.Equal(["1"], await Ids(b, Req(t1, new TermNode("alpha"))));
        Assert.Empty(await Ids(b, Req(t2, new TermNode("alpha"))));
        Assert.Equal("Public beta", (string)(await b.GetAsync(t2, "products", "1"))!.Fields["title"]!);
        Assert.Null(await b.GetAsync("someone-else", "products", "1"));
        Assert.Equal(1, await b.CountAsync(t1, "products"));

        Assert.Equal(1, await b.DeleteWhereAsync(t1, "products", [SearchFilter.Eq("status", "open")], Shop.Products));
        Assert.Equal(1, await b.CountAsync(t2, "products"));                             // the other tenant's identical row is untouched
    }

    [Fact]
    public async Task Facets_count_keyword_arrays_and_booleans_over_the_matching_documents()
    {
        var (b, t, _) = await Setup(
            Shop.Doc("1", "Red shoes", tags: ["sale", "new"], status: "open", active: true),
            Shop.Doc("2", "Red boots", tags: ["sale"], status: "open", active: false),
            Shop.Doc("3", "Blue shoes", tags: ["new"], status: "closed", active: true));

        var all = await b.FacetsAsync(Req(t), [new FacetSpec("tags"), new FacetSpec("status"), new FacetSpec("active")], Shop.Products);
        Assert.Equal([("new", 2L), ("sale", 2L)], all.Facets["tags"].Select(x => (x.Value, x.Count)));
        Assert.Equal([("open", 2L), ("closed", 1L)], all.Facets["status"].Select(x => (x.Value, x.Count)));
        Assert.Equal([("true", 2L), ("false", 1L)], all.Facets["active"].Select(x => (x.Value, x.Count)));

        var scoped = await b.FacetsAsync(Req(t, new TermNode("red")), [new FacetSpec("tags"), new FacetSpec("status", 1)], Shop.Products);
        Assert.Equal([("sale", 2L), ("new", 1L)], scoped.Facets["tags"].Select(x => (x.Value, x.Count)));
        Assert.Equal([("open", 2L)], scoped.Facets["status"].Select(x => (x.Value, x.Count)));

        var filtered = await b.FacetsAsync(Req(t, null, SearchFilter.Eq("active", true)), [new FacetSpec("status")], Shop.Products);
        Assert.Equal([("closed", 1L), ("open", 1L)], filtered.Facets["status"].Select(x => (x.Value, x.Count)));

        await Assert.ThrowsAsync<InvalidQueryException>(() => b.FacetsAsync(Req(t), [new FacetSpec("title")], Shop.Products));
    }

    [Fact]
    public async Task Delete_where_supports_retention_by_date()
    {
        var (b, t, _) = await Setup(
            Shop.Doc("old1", "x", created: "2025-01-01T00:00:00Z"), Shop.Doc("old2", "x", created: "2025-06-01T00:00:00Z"), Shop.Doc("new", "x", created: "2026-03-01T00:00:00Z"), Shop.Doc("undated", "x"));
        Assert.Equal(2, await b.DeleteWhereAsync(t, "products", [SearchFilter.Lt("created", "2026-01-01T00:00:00Z")], Shop.Products));
        Assert.Equal(["new", "undated"], await SortedIds(b, Req(t)));
    }

    [Fact]
    public async Task Invalid_queries_and_documents_are_rejected_with_specific_errors()
    {
        var (b, t, _) = await Setup(Shop.Doc("1", "x"));
        await Assert.ThrowsAsync<InvalidQueryException>(() => b.SearchAsync(Req(t, null, SearchFilter.Eq("nope", "x")), Shop.Products));
        await Assert.ThrowsAsync<InvalidQueryException>(() => b.SearchAsync(Req(t, null, SearchFilter.Eq("title", "x")), Shop.Products));          // text fields aren't filterable
        await Assert.ThrowsAsync<InvalidQueryException>(() => b.SearchAsync(Req(t, null, SearchFilter.Eq("price", "abc")), Shop.Products));
        await Assert.ThrowsAsync<InvalidQueryException>(() => b.SearchAsync(Req(t, new TermNode("x", "status")), Shop.Products));                  // scoped to a non-text field
        await Assert.ThrowsAsync<InvalidQueryException>(() => b.SearchAsync(Req(t) with { Sort = [new SortSpec("title")] }, Shop.Products));
        await Assert.ThrowsAsync<InvalidQueryException>(() => b.SearchAsync(Req(t) with { Limit = 0 }, Shop.Products));
        await Assert.ThrowsAsync<InvalidQueryException>(() => b.SearchAsync(Req(t) with { Limit = 5000 }, Shop.Products));

        Task Put(IndexDocument d) => b.WriteBatchAsync([IndexOperation.Upsert(t, "products", d)], Shop.All);
        await Assert.ThrowsAsync<InvalidDocumentException>(() => Put(new IndexDocument("x", new JsonObject { ["price"] = "cheap" })));
        await Assert.ThrowsAsync<InvalidDocumentException>(() => Put(new IndexDocument("x", new JsonObject { ["active"] = "yes" })));
        await Assert.ThrowsAsync<InvalidDocumentException>(() => Put(new IndexDocument("x", new JsonObject { ["created"] = "not a date" })));
        await Assert.ThrowsAsync<InvalidDocumentException>(() => Put(new IndexDocument("x", new JsonObject { ["status"] = 5 })));
        await Assert.ThrowsAsync<InvalidDocumentException>(() => Put(new IndexDocument("", new JsonObject())));
        await Assert.ThrowsAsync<UnknownCollectionException>(() => b.WriteBatchAsync([IndexOperation.Upsert(t, "ghosts", Shop.Doc("1", "x"))], Shop.All));
    }
}

public class InMemoryContractTests : SearchBackendContract
{
    protected override Task<(ISearchBackend, FakeTime)?> CreateAsync()
    {
        var time = new FakeTime(new DateTimeOffset(2026, 3, 1, 12, 0, 0, TimeSpan.Zero));
        return Task.FromResult<(ISearchBackend, FakeTime)?>((new InMemorySearchBackend(time), time));
    }
}

public sealed class PgFixture : IAsyncLifetime
{
    private PostgreSqlContainer? _c;
    public NpgsqlDataSource? DataSource { get; private set; }
    public string? Reason { get; private set; }

    public async ValueTask InitializeAsync()
    {
        try
        {
            _c = new PostgreSqlBuilder("postgres:17-alpine").Build();
            await _c.StartAsync();
            DataSource = NpgsqlDataSource.Create(_c.GetConnectionString());
            await new PostgresSearchBackend(DataSource, new PostgresBackendOptions { EnableRls = true }).EnsureSchemaAsync();
        }
        catch (Exception ex) { Reason = "Docker/Postgres unavailable: " + ex.GetType().Name; DataSource = null; }
    }

    public async ValueTask DisposeAsync()
    {
        if (DataSource is not null) await DataSource.DisposeAsync();
        if (_c is not null) await _c.DisposeAsync();
    }
}

/// <summary>The same contract against real Postgres full-text search. Skipped when Docker is unavailable.</summary>
public class PostgresContractTests(PgFixture pg) : SearchBackendContract, IClassFixture<PgFixture>
{
    protected override Task<(ISearchBackend, FakeTime)?> CreateAsync()
    {
        if (pg.DataSource is null) return Task.FromResult<(ISearchBackend, FakeTime)?>(null);
        var time = new FakeTime(new DateTimeOffset(2026, 3, 1, 12, 0, 0, TimeSpan.Zero));
        return Task.FromResult<(ISearchBackend, FakeTime)?>((new PostgresSearchBackend(pg.DataSource, new PostgresBackendOptions { EnableRls = true }, time), time));
    }
}
