# Cistern

High-throughput, buffered document indexing with a swappable search store. Version 1 uses Postgres full-text search. Cistern is the write side; you read the data back with **Strata** (and Compass and Lens build on both).

Use it to make your data searchable without running a separate search server, while keeping the option to move to Elasticsearch or OpenSearch later without changing callers.

## Install

```bash
dotnet add package abderrelmsd.Cistern
```

## Quick start

```csharp
services.AddCistern(o => o.Collections.Add(new CollectionDefinition("products",
[
    new("title", FieldType.Text) { Weight = TextWeight.A },
    new("description", FieldType.Text) { Weight = TextWeight.C },
    new("status", FieldType.Keyword), new("tags", FieldType.Keyword),
    new("price", FieldType.Number), new("created", FieldType.Date),
]) { Language = "english" }));

services.AddCisternPostgres(dataSource);                    // omit for the in-memory backend
await app.Services.GetRequiredService<PostgresSearchBackend>().EnsureSchemaAsync();   // table, GIN indexes, tenant RLS

await writer.IndexDocumentAsync(tenantId, "products", new IndexDocument("sku-1", json));    // buffered
await writer.FlushAsync();                                   // wait until it is searchable
await writer.DeleteDocumentAsync(tenantId, "products", "sku-1");
await writer.DeleteWhereAsync(tenantId, "products", [SearchFilter.Lt("created", cutoff)]);  // retention
```

## Collections and fields

A `CollectionDefinition` lists the indexed fields. Other JSON fields are stored and returned with hits but are not searchable.

| Field type | Use |
|---|---|
| `Text` | Full-text search, with a weight from A (most important) to D and the collection's `Language` |
| `Keyword` | Exact strings or arrays of strings: filter, sort and facet |
| `Number`, `Date`, `Boolean` | Filter and sort |

Text fields are not filterable, and keyword fields are not full-text searchable: two field types, two clear jobs. Stored values must be strictly typed (JSON numbers and booleans, ISO dates, string keywords). Violations are rejected with `InvalidDocumentException` when you enqueue.

## Buffered, coalescing writes

`IndexDocumentAsync` validates and queues. A background loop writes when `BatchSize` documents are waiting or `FlushInterval` has passed. Within a batch only the last operation per (tenant, collection, id) is applied, so a hot document costs one write, not thousands.

The buffer is bounded (`BufferCapacity`). When it is full, callers wait (back-pressure) instead of documents being lost. `FlushAsync` completes after everything queued before it has been written: near-real-time search, not read-your-writes. Shutdown drains the buffer.

**The buffer is in memory.** A process crash loses operations that were not flushed, so the source of truth must be able to re-index. Cistern is an index, not a system of record.

## Failures

Transient errors are retried with exponential backoff. A batch that still fails for a non-outage reason is split in halves until the one poison document is isolated, so its neighbours still get written; outages (timeouts, I/O errors, transient Npgsql errors) are not split. Whatever cannot be written goes to `IIndexFailureHandler` (default: the error log) and is never silently dropped.

## Tenancy

Every call takes a tenant id. Postgres statements filter on `tenant_id`, and Bedrock's RLS policy is enabled on the table with `app.tenant_id` set per transaction from the explicit tenant argument, so a forgotten filter fails closed. Writes are grouped per tenant. Cross-tenant operations (a `null` tenant for delete or count, used by Lens for retention) need a `SystemDataSource` whose role bypasses RLS.

## Deletes are hard

Erasure and retention physically remove documents (`DeleteWhereAsync`). History belongs in Chronicle.

## Plugging in another store

Implement `ISearchBackend` (write batch, search, facets, get, count, delete-where). It receives a **store-neutral query tree** (`QueryNode`, `SearchFilter`, `SortSpec`), and only your adapter translates it, so Strata's query language and all consumers stay unchanged. The test suite ships `SearchBackendContract`, a behavioural specification (terms, phrases, prefixes, boolean logic, field scoping, ranking by field weight, filters, sorting with missing values last, stable paging, facets, tenant isolation, retention deletes and validation errors). It runs against the in-memory backend and against Postgres when Docker is available, and a new adapter is verified by inheriting the same tests.

## Limits

Page limit at most 1000, offset at most 100,000, document at most 1 million characters, and text per field is truncated to 500,000 characters. Deep paging and giant documents belong in a different tool.

## Postgres notes

- Stop words (for example with the `english` configuration) can make a query term match nothing where the in-memory reference matches everything. The contract tests use the `simple` configuration.
- Field-scoped queries compute a tsvector per row (not index-assisted); unscoped queries use the GIN index.
- The Postgres backend is covered by Testcontainers tests that need Docker, which were not run where this was built. Run them first.

## Configuration

Section `Cistern`.

| Option | Default | Meaning |
|---|---|---|
| `Collections` | empty | The collections to register |
| `BatchSize` | `500` | Documents that trigger a write |
| `FlushInterval` | `500 ms` | Longest wait before writing a partial batch |
| `BufferCapacity` | `20000` | Queued operations before back-pressure |
| `MaxWriteAttempts` | `5` | Attempts per batch |
| `RetryDelay` | `250 ms` | Base retry delay |
| `DrainTimeout` | `30 s` | How long shutdown waits to drain the buffer |

Postgres options: `EnableRls` (default `true`) and `SystemDataSource`.

## Depends on

Bedrock (for the RLS convention; uses Npgsql for the Postgres backend).
