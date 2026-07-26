using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Cistern.Tests;

/// <summary>Wraps a backend to observe and disturb writes.</summary>
public sealed class SpyBackend(ISearchBackend inner) : ISearchBackend
{
    public List<int> BatchSizes { get; } = [];
    public List<IndexOperation> Written { get; } = [];
    public int FailNext;
    public Func<IReadOnlyList<IndexOperation>, bool>? FailWhen;
    public int Calls;

    public Task EnsureCollectionAsync(CollectionDefinition c, CancellationToken ct = default) => inner.EnsureCollectionAsync(c, ct);

    public async Task WriteBatchAsync(IReadOnlyList<IndexOperation> ops, IReadOnlyDictionary<string, CollectionDefinition> cols, CancellationToken ct = default)
    {
        Interlocked.Increment(ref Calls);
        if (Interlocked.Decrement(ref FailNext) >= 0) throw new InvalidOperationException("backend down");
        if (FailWhen?.Invoke(ops) == true) throw new InvalidOperationException("permanent failure");
        await inner.WriteBatchAsync(ops, cols, ct);
        lock (this) { BatchSizes.Add(ops.Count); Written.AddRange(ops); }
    }

    public Task<SearchResponse> SearchAsync(SearchRequest r, CollectionDefinition c, CancellationToken ct = default) => inner.SearchAsync(r, c, ct);
    public Task<FacetResponse> FacetsAsync(SearchRequest r, IReadOnlyList<FacetSpec> f, CollectionDefinition c, CancellationToken ct = default) => inner.FacetsAsync(r, f, c, ct);
    public Task<IndexDocument?> GetAsync(string t, string c, string id, CancellationToken ct = default) => inner.GetAsync(t, c, id, ct);
    public Task<long> CountAsync(string? t, string c, CancellationToken ct = default) => inner.CountAsync(t, c, ct);
    public Task<long> DeleteWhereAsync(string? t, string c, IReadOnlyList<SearchFilter> f, CollectionDefinition d, CancellationToken ct = default) => inner.DeleteWhereAsync(t, c, f, d, ct);
}

public sealed class CollectingFailures : IIndexFailureHandler
{
    public List<IndexOperation> Failed { get; } = [];
    public List<Exception> Errors { get; } = [];
    public Task OnWriteFailedAsync(IReadOnlyList<IndexOperation> ops, Exception error, CancellationToken ct) { lock (this) { Failed.AddRange(ops); Errors.Add(error); } return Task.CompletedTask; }
}

public sealed class Pipeline : IAsyncDisposable
{
    public ServiceProvider Sp { get; }
    public SpyBackend Backend { get; }
    public CollectingFailures Failures { get; } = new();
    public IIndexWriter Writer => Sp.GetRequiredService<IIndexWriter>();
    private readonly List<IHostedService> _hosts = [];

    public Pipeline(Action<CisternOptions>? configure = null)
    {
        Backend = new SpyBackend(new InMemorySearchBackend());
        var s = new ServiceCollection();
        s.AddLogging(b => b.SetMinimumLevel(LogLevel.None));
        s.AddSingleton<ISearchBackend>(Backend);
        s.AddSingleton<IIndexFailureHandler>(Failures);
        s.AddCistern(o =>
        {
            o.Collections.Add(Shop.Products);
            o.FlushInterval = TimeSpan.FromMilliseconds(50); o.RetryDelay = TimeSpan.FromMilliseconds(2);
            configure?.Invoke(o);
        });
        Sp = s.BuildServiceProvider();
    }

    public async Task StartAsync() { foreach (var h in Sp.GetServices<IHostedService>()) { _hosts.Add(h); await h.StartAsync(default); } }

    public async ValueTask DisposeAsync()
    {
        foreach (var h in _hosts) await h.StopAsync(new CancellationTokenSource(3000).Token);
        await Sp.DisposeAsync();
    }
}

public class WriterTests
{
    [Fact]
    public async Task Documents_become_searchable_after_a_flush_and_batches_respect_the_size()
    {
        await using var p = new Pipeline(o => { o.BatchSize = 10; o.FlushInterval = TimeSpan.FromSeconds(30); });
        await p.StartAsync();
        await p.Writer.IndexDocumentsAsync("t1", "products", Enumerable.Range(1, 25).Select(i => Shop.Doc($"d{i}", $"Widget {i}")));
        await p.Writer.FlushAsync();

        Assert.Equal(25, await p.Backend.CountAsync("t1", "products"));
        Assert.All(p.Backend.BatchSizes, n => Assert.True(n <= 10));
        Assert.Equal(25, p.Backend.BatchSizes.Sum());
    }

    [Fact]
    public async Task Writes_are_buffered_until_the_interval_elapses()
    {
        await using var p = new Pipeline(o => o.FlushInterval = TimeSpan.FromMilliseconds(150));
        await p.StartAsync();
        await p.Writer.IndexDocumentAsync("t1", "products", Shop.Doc("a", "Lamp"));
        Assert.Equal(0, await p.Backend.CountAsync("t1", "products"));                           // still buffered
        for (var i = 0; i < 100 && await p.Backend.CountAsync("t1", "products") == 0; i++) await Task.Delay(20);
        Assert.Equal(1, await p.Backend.CountAsync("t1", "products"));                           // written without an explicit flush
    }

    [Fact]
    public async Task Repeated_updates_of_one_document_are_coalesced_into_a_single_write()
    {
        await using var p = new Pipeline(o => o.FlushInterval = TimeSpan.FromSeconds(30));
        await p.StartAsync();
        for (var i = 1; i <= 50; i++) await p.Writer.IndexDocumentAsync("t1", "products", Shop.Doc("hot", $"Version {i}", price: i));
        await p.Writer.DeleteDocumentAsync("t1", "products", "gone");
        await p.Writer.FlushAsync();

        Assert.Equal(2, p.Backend.Written.Count);                                                // one upsert (the last) + one delete
        var doc = await p.Backend.GetAsync("t1", "products", "hot");
        Assert.Equal("Version 50", (string)doc!.Fields["title"]!);
    }

    [Fact]
    public async Task Order_is_preserved_within_a_document_so_delete_after_index_wins()
    {
        await using var p = new Pipeline(o => o.FlushInterval = TimeSpan.FromSeconds(30));
        await p.StartAsync();
        await p.Writer.IndexDocumentAsync("t1", "products", Shop.Doc("x", "Temp"));
        await p.Writer.DeleteDocumentAsync("t1", "products", "x");
        await p.Writer.IndexDocumentAsync("t1", "products", Shop.Doc("y", "Keep"));
        await p.Writer.FlushAsync();
        Assert.Null(await p.Backend.GetAsync("t1", "products", "x"));
        Assert.NotNull(await p.Backend.GetAsync("t1", "products", "y"));
    }

    [Fact]
    public async Task Bad_documents_and_unknown_collections_are_rejected_immediately()
    {
        await using var p = new Pipeline();
        await p.StartAsync();
        await Assert.ThrowsAsync<UnknownCollectionException>(async () => await p.Writer.IndexDocumentAsync("t1", "ghosts", Shop.Doc("a", "x")));
        await Assert.ThrowsAsync<InvalidDocumentException>(async () => await p.Writer.IndexDocumentAsync("t1", "products", new IndexDocument("a", new JsonObject { ["price"] = "free" })));
        await Assert.ThrowsAsync<InvalidDocumentException>(async () => await p.Writer.IndexDocumentAsync("", "products", Shop.Doc("a", "x")));
        await p.Writer.FlushAsync();
        Assert.Equal(0, p.Backend.Calls);
    }

    [Fact]
    public async Task Transient_backend_failures_are_retried_and_nothing_is_lost()
    {
        await using var p = new Pipeline(o => o.MaxWriteAttempts = 5);
        p.Backend.FailNext = 2;
        await p.StartAsync();
        await p.Writer.IndexDocumentAsync("t1", "products", Shop.Doc("a", "Lamp"));
        await p.Writer.FlushAsync();
        Assert.Equal(1, await p.Backend.CountAsync("t1", "products"));
        Assert.Equal(3, p.Backend.Calls);
        Assert.Empty(p.Failures.Failed);
    }

    [Fact]
    public async Task Operations_that_still_fail_after_all_attempts_go_to_the_failure_handler()
    {
        await using var p = new Pipeline(o => o.MaxWriteAttempts = 3);
        p.Backend.FailNext = 100;
        await p.StartAsync();
        await p.Writer.IndexDocumentAsync("t1", "products", Shop.Doc("a", "Lamp"));
        await p.Writer.FlushAsync();
        Assert.Equal(3, p.Backend.Calls);
        Assert.Equal(["a"], p.Failures.Failed.Select(f => f.DocumentId));
        Assert.IsType<InvalidOperationException>(p.Failures.Errors.Single());

        p.Backend.FailNext = 0;
        await p.Writer.IndexDocumentAsync("t1", "products", Shop.Doc("b", "Chair"));           // the pipeline keeps working afterwards
        await p.Writer.FlushAsync();
        Assert.NotNull(await p.Backend.GetAsync("t1", "products", "b"));
    }

    [Fact]
    public async Task One_poison_document_does_not_sink_its_batch()
    {
        await using var p = new Pipeline(o => { o.FlushInterval = TimeSpan.FromSeconds(30); o.MaxWriteAttempts = 2; });
        p.Backend.FailWhen = ops => ops.Any(o => o.DocumentId == "poison");
        await p.StartAsync();
        await p.Writer.IndexDocumentsAsync("t1", "products", [Shop.Doc("a", "A"), Shop.Doc("poison", "P"), Shop.Doc("b", "B")]);
        await p.Writer.FlushAsync();
        Assert.Equal(2, await p.Backend.CountAsync("t1", "products"));
        Assert.Equal(["poison"], p.Failures.Failed.Select(f => f.DocumentId));
    }

    [Fact]
    public async Task Shutdown_drains_whatever_is_still_buffered()
    {
        var p = new Pipeline(o => o.FlushInterval = TimeSpan.FromMinutes(5));
        await p.StartAsync();
        await p.Writer.IndexDocumentsAsync("t1", "products", Enumerable.Range(1, 7).Select(i => Shop.Doc($"d{i}", "x")));
        await p.DisposeAsync();                                                                   // StopAsync drains
        Assert.Equal(7, await p.Backend.CountAsync("t1", "products"));
    }

    [Fact]
    public async Task A_full_buffer_applies_back_pressure_instead_of_dropping_documents()
    {
        await using var p = new Pipeline(o => { o.BatchSize = 5; o.BufferCapacity = 5; o.FlushInterval = TimeSpan.FromMilliseconds(20); });
        await p.StartAsync();
        var writes = Enumerable.Range(1, 200).Select(async i => await p.Writer.IndexDocumentAsync("t1", "products", Shop.Doc($"d{i}", "x")));
        await Task.WhenAll(writes);
        await p.Writer.FlushAsync();
        Assert.Equal(200, await p.Backend.CountAsync("t1", "products"));
    }

    [Fact]
    public async Task Delete_where_and_multiple_tenants_go_through_the_writer()
    {
        await using var p = new Pipeline();
        await p.StartAsync();
        await p.Writer.IndexDocumentAsync("t1", "products", Shop.Doc("a", "x", created: "2020-01-01T00:00:00Z"));
        await p.Writer.IndexDocumentAsync("t2", "products", Shop.Doc("a", "x", created: "2020-01-01T00:00:00Z"));
        await p.Writer.FlushAsync();

        Assert.Equal(1, await p.Writer.DeleteWhereAsync("t1", "products", [SearchFilter.Lt("created", "2021-01-01T00:00:00Z")]));
        Assert.Equal(1, await p.Backend.CountAsync("t2", "products"));
        Assert.Equal(1, await p.Writer.DeleteWhereAsync(null, "products", [SearchFilter.Lt("created", "2021-01-01T00:00:00Z")]));       // cross-tenant, ops only
        Assert.Equal(0, await p.Backend.CountAsync(null, "products"));
    }

    [Fact]
    public void Option_and_collection_definitions_are_validated()
    {
        var s = new ServiceCollection().AddLogging();
        s.AddCistern(o => { o.BatchSize = 0; o.Collections.Add(new CollectionDefinition("Bad Name", [new FieldDefinition("f", FieldType.Text), new FieldDefinition("f", FieldType.Keyword)]) { Language = "en glish" }); });
        var ex = Assert.Throws<Microsoft.Extensions.Options.OptionsValidationException>(() => s.BuildServiceProvider().GetRequiredService<Microsoft.Extensions.Options.IOptions<CisternOptions>>().Value);
        Assert.Contains(ex.Failures, f => f.Contains("BatchSize"));
        Assert.Contains(ex.Failures, f => f.Contains("Bad Name"));
        Assert.Contains(ex.Failures, f => f.Contains("Language"));
        Assert.Contains(ex.Failures, f => f.Contains("defined more than once"));
        Assert.Throws<ArgumentException>(() => new ServiceCollection().AddCisternCollection(new CollectionDefinition("BAD", [])));
    }
}
