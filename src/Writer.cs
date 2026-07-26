using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Cistern;

public sealed class CisternOptions
{
    public const string SectionName = "Cistern";
    /// <summary>Documents per backend write.</summary>
    public int BatchSize { get; set; } = 500;
    /// <summary>The longest a document waits in the buffer before being written.</summary>
    public TimeSpan FlushInterval { get; set; } = TimeSpan.FromMilliseconds(500);
    /// <summary>Buffered operations before <see cref="IIndexWriter.IndexDocumentAsync"/> starts to wait (back-pressure).</summary>
    public int BufferCapacity { get; set; } = 20_000;
    public int MaxWriteAttempts { get; set; } = 5;
    public TimeSpan RetryDelay { get; set; } = TimeSpan.FromMilliseconds(250);
    /// <summary>How long shutdown waits to drain the buffer.</summary>
    public TimeSpan DrainTimeout { get; set; } = TimeSpan.FromSeconds(30);
    public List<CollectionDefinition> Collections { get; set; } = [];
}

internal sealed class CisternOptionsValidator : IValidateOptions<CisternOptions>
{
    public ValidateOptionsResult Validate(string? name, CisternOptions o)
    {
        var errors = new List<string>();
        if (o.BatchSize is < 1 or > 10_000) errors.Add("BatchSize must be 1-10000.");
        if (o.FlushInterval <= TimeSpan.Zero) errors.Add("FlushInterval must be positive.");
        if (o.BufferCapacity < o.BatchSize) errors.Add("BufferCapacity must be at least BatchSize.");
        if (o.MaxWriteAttempts < 1) errors.Add("MaxWriteAttempts must be >= 1.");
        foreach (var c in o.Collections) errors.AddRange(c.Validate());
        foreach (var d in o.Collections.GroupBy(c => c.Name).Where(g => g.Count() > 1)) errors.Add($"Collection '{d.Key}' is registered twice.");
        return errors.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(errors);
    }
}

/// <summary>The write side. Writes are buffered and applied in batches (near-real-time: a document becomes searchable after the next flush).</summary>
public interface IIndexWriter
{
    /// <summary>Queues a document (replacing any earlier version with the same id). Returns once queued — use <see cref="FlushAsync"/> to wait for it to be searchable.</summary>
    /// <exception cref="UnknownCollectionException"/><exception cref="InvalidDocumentException"/>
    ValueTask IndexDocumentAsync(string tenantId, string collection, IndexDocument document, CancellationToken cancellationToken = default);

    ValueTask IndexDocumentsAsync(string tenantId, string collection, IEnumerable<IndexDocument> documents, CancellationToken cancellationToken = default);

    ValueTask DeleteDocumentAsync(string tenantId, string collection, string documentId, CancellationToken cancellationToken = default);

    /// <summary>Non-blocking variant for lossy telemetry: queues the document if there is room and returns false (dropping it) when the buffer is full. Invalid documents still throw.</summary>
    bool TryIndexDocument(string tenantId, string collection, IndexDocument document);

    /// <summary>Completes when everything queued before this call has been written (or given up on after retries — see <see cref="IIndexFailureHandler"/>).</summary>
    Task FlushAsync(CancellationToken cancellationToken = default);

    /// <summary>Hard-deletes matching documents right away (retention, erasure). A null tenant means every tenant — ops only.</summary>
    Task<long> DeleteWhereAsync(string? tenantId, string collection, IReadOnlyList<SearchFilter> filters, CancellationToken cancellationToken = default);
}

/// <summary>Told about operations that could not be written after all retries. The default logs them at error level; provide your own to dead-letter to Relay, alert, etc.</summary>
public interface IIndexFailureHandler
{
    Task OnWriteFailedAsync(IReadOnlyList<IndexOperation> operations, Exception error, CancellationToken cancellationToken);
}

internal sealed class LoggingFailureHandler(ILogger<LoggingFailureHandler> logger) : IIndexFailureHandler
{
    public Task OnWriteFailedAsync(IReadOnlyList<IndexOperation> ops, Exception error, CancellationToken ct)
    {
        logger.LogError(error, "Dropped {Count} index operation(s) after retries (first: {Tenant}/{Collection}/{Id})", ops.Count, ops[0].TenantId, ops[0].Collection, ops[0].DocumentId);
        return Task.CompletedTask;
    }
}

public interface ICollectionRegistry
{
    CollectionDefinition Get(string name);
    bool TryGet(string name, out CollectionDefinition definition);
    IReadOnlyDictionary<string, CollectionDefinition> All { get; }
}

internal sealed class CollectionRegistry(IOptions<CisternOptions> options, IEnumerable<CollectionDefinition> extra) : ICollectionRegistry
{
    public IReadOnlyDictionary<string, CollectionDefinition> All { get; } = options.Value.Collections.Concat(extra).ToDictionary(c => c.Name, StringComparer.Ordinal);
    public bool TryGet(string name, out CollectionDefinition d) => All.TryGetValue(name, out d!);
    public CollectionDefinition Get(string name) => All.TryGetValue(name, out var d) ? d : throw new UnknownCollectionException(name);
}

internal sealed class IndexWriter : BackgroundService, IIndexWriter
{
    private abstract record Item;
    private sealed record Op(IndexOperation Operation) : Item;
    private sealed record Marker(TaskCompletionSource Done) : Item;

    private readonly Channel<Item> _channel;
    private readonly ISearchBackend _backend;
    private readonly ICollectionRegistry _collections;
    private readonly IIndexFailureHandler _failures;
    private readonly CisternOptions _o;
    private readonly TimeProvider _time;
    private readonly ILogger<IndexWriter> _logger;

    public IndexWriter(ISearchBackend backend, ICollectionRegistry collections, IIndexFailureHandler failures, IOptions<CisternOptions> options, TimeProvider time, ILogger<IndexWriter> logger)
    {
        (_backend, _collections, _failures, _o, _time, _logger) = (backend, collections, failures, options.Value, time, logger);
        _channel = Channel.CreateBounded<Item>(new BoundedChannelOptions(_o.BufferCapacity) { FullMode = BoundedChannelFullMode.Wait, SingleReader = true });
    }

    // ---- API ------------------------------------------------------------------------------------------------

    public ValueTask IndexDocumentAsync(string tenantId, string collection, IndexDocument d, CancellationToken ct = default)
        => Enqueue(IndexOperation.Upsert(tenantId, collection, d), ct);

    public async ValueTask IndexDocumentsAsync(string tenantId, string collection, IEnumerable<IndexDocument> docs, CancellationToken ct = default)
    {
        foreach (var d in docs) await Enqueue(IndexOperation.Upsert(tenantId, collection, d), ct);
    }

    public ValueTask DeleteDocumentAsync(string tenantId, string collection, string id, CancellationToken ct = default)
        => Enqueue(IndexOperation.Delete(tenantId, collection, id), ct);

    public bool TryIndexDocument(string tenantId, string collection, IndexDocument d)
    {
        var op = IndexOperation.Upsert(tenantId, collection, d);
        SearchValidation.ValidateDocument(op, _collections.Get(collection));
        return _channel.Writer.TryWrite(new Op(op));
    }

    public async Task FlushAsync(CancellationToken ct = default)
    {
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await _channel.Writer.WriteAsync(new Marker(done), ct);
        await done.Task.WaitAsync(ct);
    }

    public Task<long> DeleteWhereAsync(string? tenantId, string collection, IReadOnlyList<SearchFilter> filters, CancellationToken ct = default)
        => _backend.DeleteWhereAsync(tenantId, collection, filters, _collections.Get(collection), ct);

    private ValueTask Enqueue(IndexOperation op, CancellationToken ct)
    {
        var def = _collections.Get(op.Collection);
        SearchValidation.ValidateDocument(op, def);                      // reject bad documents at the door, not in a background batch
        return _channel.Writer.WriteAsync(new Op(op), ct);
    }

    // ---- the flush loop -------------------------------------------------------------------------------------

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        foreach (var c in _collections.All.Values) await _backend.EnsureCollectionAsync(c, stoppingToken);

        var reader = _channel.Reader;
        var pending = new List<IndexOperation>(_o.BatchSize);
        var markers = new List<TaskCompletionSource>();

        try
        {
            while (await reader.WaitToReadAsync(stoppingToken))
            {
                using var window = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                window.CancelAfter(_o.FlushInterval);
                try
                {
                    while (pending.Count < _o.BatchSize && markers.Count == 0)
                    {
                        if (!reader.TryRead(out var item)) { if (!await reader.WaitToReadAsync(window.Token)) break; continue; }
                        if (item is Op o) pending.Add(o.Operation); else markers.Add(((Marker)item).Done);
                    }
                }
                catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested) { /* flush interval elapsed */ }

                await FlushAsync(pending, markers, stoppingToken);
            }
        }
        catch (OperationCanceledException) { }
        await DrainAsync(pending, markers);
    }

    private async Task DrainAsync(List<IndexOperation> pending, List<TaskCompletionSource> markers)
    {
        _channel.Writer.TryComplete();
        using var cts = new CancellationTokenSource(_o.DrainTimeout);
        try
        {
            while (_channel.Reader.TryRead(out var item)) { if (item is Op o) pending.Add(o.Operation); else markers.Add(((Marker)item).Done); }
            await FlushAsync(pending, markers, cts.Token);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Could not drain {Count} buffered index operation(s) on shutdown", pending.Count);
            foreach (var m in markers) m.TrySetResult();
        }
    }

    private async Task FlushAsync(List<IndexOperation> pending, List<TaskCompletionSource> markers, CancellationToken ct)
    {
        if (pending.Count > 0)
        {
            // coalesce: only the last operation per document matters, which is what removes write amplification for hot documents
            var latest = new Dictionary<(string, string, string), IndexOperation>();
            foreach (var op in pending) latest[(op.TenantId, op.Collection, op.DocumentId)] = op;
            await WriteWithRetryAsync([.. latest.Values], ct);
            pending.Clear();
        }
        foreach (var m in markers) m.TrySetResult();
        markers.Clear();
    }

    private async Task WriteWithRetryAsync(IReadOnlyList<IndexOperation> ops, CancellationToken ct, int? attempts = null)
    {
        var max = attempts ?? _o.MaxWriteAttempts;
        Exception? last = null;
        for (var attempt = 1; attempt <= max; attempt++)
        {
            try { await _backend.WriteBatchAsync(ops, _collections.All, ct); return; }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { throw; }
            catch (Exception ex) when (ex is InvalidDocumentException or UnknownCollectionException) { last = ex; break; }    // deterministic: retrying can't help
            catch (Exception ex)
            {
                last = ex;
                _logger.LogWarning(ex, "Index write failed (attempt {Attempt}/{Max})", attempt, max);
                if (attempt < max) await Task.Delay(TimeSpan.FromTicks(_o.RetryDelay.Ticks * (1L << (attempt - 1))), _time, ct);
            }
        }

        // A batch that keeps failing for a reason other than the store being unreachable probably contains one bad document.
        // Bisect so the good ones still get indexed and only the offenders reach the failure handler.
        if (ops.Count > 1 && !IsOutage(last!))
        {
            var mid = ops.Count / 2;
            await WriteWithRetryAsync([.. ops.Take(mid)], ct, attempts: 1);
            await WriteWithRetryAsync([.. ops.Skip(mid)], ct, attempts: 1);
            return;
        }
        await _failures.OnWriteFailedAsync(ops, last!, CancellationToken.None);
    }

    private static bool IsOutage(Exception ex) => ex is TimeoutException or IOException or System.Net.Sockets.SocketException or Npgsql.NpgsqlException { IsTransient: true };
}

public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers the buffered index writer (a hosted service) and the collection registry. The store defaults to the in-memory backend; call
    /// <see cref="AddCisternPostgres"/> for Postgres full-text search.
    /// </summary>
    public static IServiceCollection AddCistern(this IServiceCollection services, Action<CisternOptions>? configure = null)
    {
        var o = services.AddOptions<CisternOptions>();
        if (configure is not null) o.Configure(configure);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<CisternOptions>, CisternOptionsValidator>());
        services.AddOptionsWithValidateOnStart<CisternOptions>();

        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<ISearchBackend>(sp => new InMemorySearchBackend(sp.GetRequiredService<TimeProvider>()));
        services.TryAddSingleton<IIndexFailureHandler, LoggingFailureHandler>();
        services.TryAddSingleton<ICollectionRegistry, CollectionRegistry>();
        services.TryAddSingleton<IndexWriter>();
        services.TryAddSingleton<IIndexWriter>(sp => sp.GetRequiredService<IndexWriter>());
        services.AddHostedService(sp => sp.GetRequiredService<IndexWriter>());
        return services;
    }

    /// <summary>Adds a collection definition (alternative to <see cref="CisternOptions.Collections"/>).</summary>
    public static IServiceCollection AddCisternCollection(this IServiceCollection services, CollectionDefinition definition)
    {
        var errors = definition.Validate();
        if (errors.Count > 0) throw new ArgumentException(string.Join("; ", errors), nameof(definition));
        return services.AddSingleton(definition);
    }

    /// <summary>Postgres full-text search as the backing store. Run <see cref="PostgresSearchBackend.EnsureSchemaAsync"/> once (or apply <see cref="PostgresSearchBackend.CreateSql"/>).</summary>
    public static IServiceCollection AddCisternPostgres(this IServiceCollection services, Npgsql.NpgsqlDataSource dataSource, Action<PostgresBackendOptions>? configure = null)
    {
        var options = new PostgresBackendOptions(); configure?.Invoke(options);
        services.RemoveAll<ISearchBackend>();
        services.AddSingleton<ISearchBackend>(sp => new PostgresSearchBackend(dataSource, options, sp.GetRequiredService<TimeProvider>()));
        services.AddSingleton(sp => (PostgresSearchBackend)sp.GetRequiredService<ISearchBackend>());
        return services;
    }
}
