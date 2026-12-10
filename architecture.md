# Usage Metering Service — Architecture

**Status:** Proposed implementation baseline (not yet implemented or benchmarked)  
**Scope:** 6–8 hour focused-work take-home; Python / FastAPI / PostgreSQL 15+  
**Service:** `usage-metering-service` | Database: `usage_metering`

## 1. Problem and scope

Record usage events for a multi-tenant SaaS product and allow each authenticated tenant to retrieve its own raw events and aggregate usage. The system must be seeded with at least 50 million realistic events, support concurrent ingestion and querying, and provide measured evidence of performance plus a defensible 10× growth analysis.

The baseline is a modular monolith backed by one PostgreSQL primary. A committed raw event is the source of truth. No billing, invoicing, quota enforcement, public tenant provisioning, event editing/deletion, cross-tenant analytics, multi-region deployment or availability SLA is required for the submission.

### Design assumptions

| Dimension | Proposed baseline |
|---|---|
| Tenants | 10,000; highly skewed activity |
| Historical events | 50,000,000 minimum over 90 days |
| Event semantics | Immutable, client-generated UUID per logical event, integer quantity |
| Ingestion | Single event or tenant-local batch, max 500 |
| Consistency | Read committed; acknowledged writes durable on primary |
| Reads | Tenant + required UTC time range; optional event type |
| Query bounds | 90-day max range, 200 max page size, hourly or daily summary |
| Tenant isolation | Opaque tenant API key and tenant-scoped SQL |
| Initial benchmark | 5,000 new events/s mixed with 100 read requests/s |
| Latency goals | Batch p95 <200ms (100 events); listing p95 <100ms; 7-day summary p95 <500ms |
| Burst | 10,000 events/s; record sustainable limit and recovery |
| Errors | Unexpected errors <0.1% at target load; dropped iterations reported separately |

All scale and latency values other than the 50M minimum are self-imposed starting goals, not employer requirements, measured results or guarantees. A 90-day dataset of 50M rows averages approximately 6.4 events/sec; the peak test is a separate stress workload, not the historical average sustained for 90 days.

## 2. Architecture overview

```mermaid
flowchart TD
    C[Authenticated SaaS tenants] --> API[FastAPI / Uvicorn]
    API --> AUTH[API key authentication + validation]
    AUTH --> ING[Ingestion module]
    AUTH --> Q[Query module]
    ING --> POOL[Bounded async Psycopg pool per worker]
    Q --> POOL
    POOL --> PG[(PostgreSQL 15 primary)]
    PG --- T[Tenants / key digests]
    PG --- P[Usage events parent]
    P --- H[16 tenant hash partitions / local B-tree indexes]
    SEED[Privileged offline seed / migrations] --> PG
    K6[k6 HTTP load generator] --> API
    MON[SQL stats / OS metrics] -. observes .-> PG
```

API modules share one deployment and database. Run two Uvicorn workers initially, each with an independent async pool. The seed/migration tool and monitoring queries use separate credentials, not the runtime API role. All regular writes and reads go to the primary, avoiding replication lag and queue-consistency complexity. PostgreSQL is a single point of failure in this baseline.

### Why this stack?

FastAPI provides validation and generated OpenAPI; Psycopg 3 gives direct access to PostgreSQL SQL, asynchronous I/O, transactions and pooling. PostgreSQL offers durable storage, MVCC, unique constraints, partition pruning and efficient B-tree queries. A queue or a separate analytics database would increase the operational and consistency burden before establishing the limits of the required database.

## 3. HTTP contract

All `/v1` endpoints use `X-API-Key: <opaque tenant API key>`. The API derives tenant identity from the credential and rejects tenant IDs in event payloads. Health endpoints are unauthenticated and expose no internals or secrets.

| Method | Path | Response | Purpose |
|---|---|---|---|
| POST | `/v1/events` | 200 | Record one event (idempotent) |
| POST | `/v1/events/batch` | 200 | Record 1–500 events atomically |
| GET | `/v1/events` | 200 | Paginated raw events |
| GET | `/v1/usage/summary` | 200 | Usage grouped by time bucket and event type |
| GET | `/health/live` | 200 | Process liveness |
| GET | `/health/ready` | 200 / 503 | Short database connectivity check |

### 3.1 Event representation

```json
{
  "event_id": "b74718eb-9d17-4b61-9585-660a66044e17",
  "event_type": "tokens_consumed",
  "quantity": 1500,
  "occurred_at": "2026-12-07T08:30:00Z",
  "metadata": {"model": "model-a", "region": "ap-south-1"}
}
```

- `event_id`: required UUID, generated once by client; scoped to tenant.
- `event_type`: required allowlisted type: `api_request`, `tokens_consumed`, `compute_ms`, `storage_bytes`, `file_upload`.
- `quantity`: strict integer from 0 to 2^63−1. Event types define units (requests, tokens, milliseconds, bytes, uploads). Storage bytes here represents an additive recorded usage quantity, not a point-in-time storage gauge; billing interpretation is out of scope.
- `occurred_at`: offset-aware timestamp normalized to UTC; no more than five minutes into the future; late historical events accepted.
- `metadata`: optional JSON object, defaults to `{}`, max 2 KiB serialized UTF-8; reject unexpected top-level fields. No arbitrary JSON metadata query in baseline.
- `ingested_at`: generated by the database on write; included in raw read responses.

Batch body: `{"events": [<event>, ...]}`. Both ingestion endpoints return the same count shape:

```json
{"received": 100, "inserted": 98, "duplicates": 2}
```

Success is sent only after commit. Repeated event IDs are ignored; the first committed payload wins, including for conflicting payloads. Within a request the first occurrence wins. Counts describe this attempt, not the original request's response. A retry after an ambiguous commit may legitimately return all duplicates. Invalid input rejects the whole batch. Limit HTTP body to 2 MiB, including chunked requests, and cap batch size independently.

### 3.2 Raw event listing

```http
GET /v1/events?from=2026-12-01T00:00:00Z&to=2026-12-07T00:00:00Z&event_type=api_request&limit=100&cursor=...
```

`from` and `to` required; half-open `[from, to)`, maximum 90 days. `event_type` optional. `limit` defaults to 100, range 1–200. Return `{ "events": [...], "next_cursor": null | "..." }` with newest events first. Fetch `limit+1` rows to detect a next page. Cursor encodes version, tenant, time bounds, event type and last `(occurred_at, event_id)`; validate all fields against the authenticated tenant and request. A base64url JSON cursor is sufficient for the baseline; it is not trusted, secret or an authorization token. A signed cursor can be added if tamper resistance is needed.

Pagination is deterministic for static data. Each request uses a new read-committed snapshot. Newly committed events sorting before the cursor may not appear in later pages; backdated events sorting after it may appear. Clients needing a stable export snapshot require a different API.

### 3.3 Usage summary

```http
GET /v1/usage/summary?from=2026-12-01T00:00:00Z&to=2026-12-07T00:00:00Z&granularity=day
```

`granularity` is `hour` or `day` (default day); optional `event_type` filter; same time bounds as listing. Return only non-empty UTC buckets, ordered by bucket then type. Partial edge buckets include only events within the requested range. No aggregation across unlike units. Use PostgreSQL `SUM(bigint)` returning numeric; serialize `total_quantity` as a decimal string to preserve precision for all clients.

```json
{
  "usage": [
    {
      "bucket": "2026-12-01T00:00:00Z",
      "event_type": "tokens_consumed",
      "event_count": 1300,
      "total_quantity": "560000"
    }
  ]
}
```

Direct aggregation includes all matching committed events visible to the statement, including late arrivals. No stale cache or rollup is part of baseline.

### 3.4 Errors and backpressure

| Status | Meaning |
|---|---|
| 401 | Missing, invalid or inactive tenant key (generic response) |
| 413 | Request body exceeds byte limit |
| 422 | Validation failure, invalid cursor, range or batch size |
| 503 | Transient database unavailable, lock/statement/pool timeout or overload; retry using same IDs |
| 500 | Unexpected internal error; no internal details exposed |

Keep errors structured and avoid echoing secrets or arbitrary metadata, including validation-error inputs. A 503 may include `Retry-After: 1`; clients should use bounded exponential backoff with jitter. Per-tenant rate limiting is an extra-time feature; current limits constrain work but do not guarantee fairness.

## 4. Physical data model

Illustrative migration SQL (apply with privileged migration role; runtime grants in section 6):

```sql
CREATE TABLE tenants (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name TEXT NOT NULL,
    api_key_hash BYTEA NOT NULL UNIQUE CHECK (octet_length(api_key_hash) = 32),
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE usage_events (
    tenant_id BIGINT NOT NULL REFERENCES tenants(id),
    event_id UUID NOT NULL,
    event_type VARCHAR(64) NOT NULL CHECK (event_type IN (
        'api_request', 'tokens_consumed', 'compute_ms', 'storage_bytes', 'file_upload'
    )),
    quantity BIGINT NOT NULL CHECK (quantity >= 0),
    occurred_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(metadata) = 'object'),
    PRIMARY KEY (tenant_id, event_id)
) PARTITION BY HASH (tenant_id);

DO $$
BEGIN
    FOR i IN 0..15 LOOP
        EXECUTE format(
            'CREATE TABLE usage_events_p%s PARTITION OF usage_events
             FOR VALUES WITH (MODULUS 16, REMAINDER %s)', i, i
        );
    END LOOP;
END $$;

CREATE INDEX idx_events_tenant_time ON usage_events
    (tenant_id, occurred_at DESC, event_id DESC);
```

Timestamp skew and serialized request/metadata limits are application validation rules; privileged seed/import tooling must maintain those contracts intentionally. The database enforces structural constraints, referential integrity and uniqueness. `now()` is the transaction-start timestamp, sufficient for ingestion bookkeeping; it is not a commit timestamp.

### 4.1 Partitioning decision

| Option | Benefits | Costs |
|---|---|---|
| Single table | Simplest operational model; may be fast enough at 50M | One large index/heap; less maintenance granularity |
| Hash by tenant | Tenant equality prunes to one child; uniqueness naturally includes tenant | Skew; one large tenant cannot span partitions; retention requires row deletes/archival strategy |
| Range by time | Time pruning; dropping old partitions is simple | A parent-level unique key must contain the time partition key, so tenant + event ID alone is not globally enforced |

Choose 16 hash partitions initially, roughly 3.125M rows per partition on average, not evenly guaranteed. PostgreSQL's hash routing selects the correct child; application code does not reproduce its hash. Partitions are on the same primary, not independent database shards. Compare against a single table if time permits; never claim partitioning alone improves write throughput.

### 4.2 Index decision for a write-heavy workload

| Index | Purpose | Cost / limitation |
|---|---|---|
| PK B-tree `(tenant_id, event_id)` | Atomic idempotency and exact event lookup | Per-event writes, random UUID locality can be poor |
| B-tree `(tenant_id, occurred_at DESC, event_id DESC)` | Tenant/time range, order and keyset pagination | Extra storage, WAL and maintenance |
| BRIN on `occurred_at` (experiment only) | Small time-range index if physically correlated | Lossy page-range rechecks; no ordered output; mixed tenants and late events reduce usefulness |
| `(tenant_id, event_type, occurred_at DESC, event_id DESC)` (optional) | Selective event-type queries | Third maintained index; only add if measured benefit justifies cost |

Avoid redundant tenant-only indexes and GIN metadata indexes in baseline. For BRIN, inspect `pg_stats.correlation` per leaf and actual plans; correlation is a heuristic, not proof. Test default B-tree fillfactor first; UUIDv7 client IDs may improve locality but must remain stable on retries. Don't mandate new UUID versions for the assignment.

## 5. Request flows and concurrency

### 5.1 Durable write and duplicate handling

```mermaid
sequenceDiagram
    participant C as Client
    participant A as FastAPI
    participant D as PostgreSQL
    C->>A: POST events + tenant key
    A->>A: Validate all events and bounds
    A->>D: Authenticate key digest
    D-->>A: Tenant identity
    A->>D: Set-based INSERT ON CONFLICT DO NOTHING (autocommit)
    D-->>A: Inserted row count and durable commit
    A-->>C: 200 received / inserted / duplicates
```

Use one set-based INSERT per batch, e.g. safe multi-row VALUES or typed UNNEST. The conceptual SQL for one row (repeat the VALUES tuple safely for batches) is:

```sql
INSERT INTO usage_events
    (tenant_id, event_id, event_type, quantity, occurred_at, metadata)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (tenant_id, event_id) DO NOTHING;
```

Use Psycopg bound parameters and Jsonb adapters. The command row count measures inserted rows. Duplicate count equals received minus inserted. SQL keeps the first input occurrence and sorts by event ID to reduce overlapping-batch deadlocks. PostgreSQL commits or rolls back the whole statement. A deadlock returns a retryable 503.

Two concurrent inserts of the same tenant/event key are resolved by PostgreSQL's unique index: one committed row remains. No application mutex, distributed lock or SERIALIZABLE isolation is required. Ordinary reads under MVCC generally do not block inserts, although CPU, buffers, I/O, locks and connection budgets are shared.

### 5.2 Query SQL

Every event read binds the authenticated tenant ID in its `WHERE` clause. Optional filters and cursor predicates use fixed SQL templates. First page omits the tuple comparison. An optional event type adds `AND event_type = %s`.

```sql
SELECT event_id, event_type, quantity, occurred_at, ingested_at, metadata
FROM usage_events
WHERE tenant_id = %s
  AND occurred_at >= %s AND occurred_at < %s
  AND (occurred_at, event_id) < (%s, %s)
ORDER BY occurred_at DESC, event_id DESC
LIMIT %s;
```

```sql
SELECT date_trunc(%s, occurred_at, 'UTC') AS bucket,
       event_type, COUNT(*) AS event_count, SUM(quantity) AS total_quantity
FROM usage_events
WHERE tenant_id = %s
  AND occurred_at >= %s AND occurred_at < %s
GROUP BY 1, 2
ORDER BY 1, 2;
```

The granularity is validated against `hour` / `day`. PostgreSQL may select an index scan, bitmap heap scan or sequential scan depending on selectivity. For large summary queries, an index finds rows but cannot avoid reading/aggregating all qualifying quantities unless an appropriate rollup or other physical optimization exists.

### 5.3 Connection and workload management

- Two Uvicorn processes; async pool per process, min 2 / max 10, so runtime connection budget ≤20. Start with max 100 waiting clients per pool and 2s acquisition timeout.
- SQL statement timeout 5s, lock timeout 2s; configure role defaults or set transaction-local values. Timeouts apply to individual statements; they do not constitute a complete HTTP request deadline. A request-level deadline is an extra hardening step.
- Authenticate and run the tenant-scoped statement in one pool checkout. Each statement uses autocommit. A single insert statement provides atomic batch writes and commits before the API returns success.
- Acquire connections only after inexpensive validation where possible. Do not hold a DB transaction during unrelated network work. Cap query ranges, page sizes and body size.
- Pool timeout or transient overload returns retryable 503 rather than spawning unlimited connections. If measurements show read queries starving writes, separate bounded read/write pools with a fixed total connection budget; defer until justified.

### 5.4 Failure semantics

| Failure | Behavior |
|---|---|
| API crashes before commit | Transaction aborts; retry with same IDs |
| API crashes after commit before response | Outcome ambiguous to caller; retry deduplicates |
| Invalid event in batch | Whole request rejected; no partial write |
| Database disconnect/timeout during commit | Outcome may be ambiguous; retry safely |
| Concurrent duplicate | Unique constraint + conflict handling prevents double count |
| Deadlock / lock timeout | Rollback; bounded retry or retryable 503 |
| Primary outage | Writes and reads unavailable; readiness fails; no false acknowledgement |
| Host/storage loss | Single-primary baseline has no HA guarantee; backup/PITR/replication are future work |

## 6. Authentication and tenant isolation

Generate at least 256 random bits for each opaque API key; store its SHA-256 digest in `tenants`. The digest is suitable for high-entropy generated tokens, not human passwords. Test fixture credentials may be reproducible and clearly marked development-only. Key distribution and rotation are outside the public API. Production transport must use TLS.

The non-owner, non-superuser runtime login inherits `usage_app`. This role can execute `public.authenticate_usage_key(bytea)` and select or insert through the event parent table. Direct tenant-table reads, direct partition access, and event updates, deletes, and truncation are denied. Migrations and seeding use separate administrative credentials.

The API keeps the authenticated tenant ID in request-local Python state. It binds that ID to every event write and read. Migration `003_remove_event_rls.sql` disables PostgreSQL Row-Level Security and drops the former tenant policy. Apply it before deploying the updated API. This removes the tenant-setting round trip and explicit transaction commands from the request path. The latency effect has yet to be measured.

Tenant isolation now depends on each query binding the authenticated tenant ID. An omitted predicate can expose other tenants’ rows, and a direct database connection using the runtime credentials can read or insert events for any tenant through the parent table.

## 7. Dataset generation and storage budget

### 7.1 Proposed reproducible distribution

| Tenant group | Tenants | Events | Average events per tenant |
|---|---:|---:|---:|
| Enterprise | 10 | 15,000,000 | 1,500,000 |
| Mid-size | 990 | 20,000,000 | ~20,202 |
| Small | 9,000 | 15,000,000 | ~1,667 |
| Total | 10,000 | 50,000,000 | 5,000 |

Use event-type proportions of approximately 50% requests, 25% tokens, 15% compute milliseconds, 7% storage bytes, 3% uploads, with varied quantities and small metadata. A fixed random seed and configurable anchor make runs repeatable. Model business-hour peaks, recent-time bias, interleaved tenants and a small fraction of out-of-order occurrence times. Ensure ingestion timestamps remain realistic and occurrence time does not exceed ingestion time for seeded data. Confirm all tenant groups represented and exact count; document any distribution approximation used by the generator.

### 7.2 Seed procedure

1. Apply migrations and create tenant fixtures with separate privileged credentials.
2. Validate a small configurable seed (e.g. 1M events) on a disposable database.
3. Populate target size using set-based `generate_series()` SQL or streaming COPY in chunks (start 500k); avoid per-row commits and 50M HTTP requests. Use stable unique IDs and record seed settings. COPY does not perform ON CONFLICT and is not the runtime idempotent ingestion path.
4. Optional secondary-index build after bulk population; restore full runtime schema before measurements. Keep logged tables and durability settings.
5. VACUUM (ANALYZE) leaves as appropriate, ANALYZE parent explicitly, capture exact COUNT(*) once and sample distributions. Capture seed duration and database/index sizes. Provide explicit reset flag or separate fresh DB; don't silently append or destroy data.

### 7.3 Storage estimate

Assuming 200 bytes of heap and 100 bytes of indexes per event, 50M events need ~15 GB (decimal), 500M ~150 GB, excluding WAL, TOAST variation, temporary files, bloat, backups and index builds. These are estimates, not measured sizes. Provision roughly 60–100 GB of free SSD space for initial experiments; adjust using the 1M-row pilot and actual host resources. Record partition sizes including child indexes; the parent has no data heap of its own.

## 8. Performance validation and observability

### 8.1 Methodology

Benchmark PostgreSQL 15 on a documented environment (suggested 4–8 vCPU, 16 GB RAM, SSD). Record CPU, RAM, disk type/capacity, Docker resource limits, app worker/pool counts, DB version/settings, dataset anchor/count, index definitions, duration, offered read/write rates, actual mix and load-generator location/resources. Keep `fsync`, `full_page_writes` and `synchronous_commit` enabled. Ensure the load generator is not the bottleneck. Warm up before measurement and label cache state; compare equivalent datasets and settings.

| Test | Proposed offered workload | Why |
|---|---|---|
| Database-only baseline | pgbench / parameterized SQL; varying clients | Distinguish DB limits from API overhead |
| Read-only | 100 req/s, listing + summary across groups | Baseline query behavior |
| Single writes | Ramp to 500 events/s | Commit overhead |
| Batch writes | 100 events/request, ramp to 5,000 events/s | Ingestion efficiency |
| Mixed | 5,000 events/s + 100 read req/s | Main acceptance evidence |
| Noisy neighbor | Most writes to one enterprise tenant; reads all groups | Skew and fairness |
| Burst / saturation | Ramp beyond targets, then reduce load | Identify first bottleneck and recovery |
| Duplicate replay | Concurrent identical/overlapping IDs | Correctness under retry contention |

Use k6 constant/ramping arrival-rate executors. Example mixed read mix: 80% listing, 20% 7-day summary; include 30/90-day enterprise summaries as a separate stress case. Use fresh IDs for new-write throughput; count committed new rows from successful responses, and verify actual DB growth. Ambiguous outcomes require reconciliation; do not label submitted IDs or duplicate counts as new events. Capture p50/p95/p99 per endpoint and tenant class where feasible, success/errors, dropped iterations and offered/achieved throughput. Run a few minutes per stage as the time budget permits; note if test duration is too short to cover multiple checkpoints.

### 8.2 Compare index alternatives

| Variant | PK | Tenant/time B-tree | BRIN time | Priority |
|---|---|---|---|---|
| A | Yes | No | No | Required comparison if feasible |
| B | Yes | Yes | No | Proposed baseline / first priority |
| C | Yes | No | Yes | Optional |
| D | Yes | Yes | Yes | Optional |

Restore equivalent initial data between runs or document differences, and keep the workload, seed distribution, cache warm-up and durability constant. Compare index storage, successful new writes/sec, read/summary p95, WAL/event and system resources. If 50M variant comparisons are too expensive, run them on a smaller explicitly labeled dataset, while still completing the baseline mixed-load test on 50M+ rows. No unsupported claims about which index wins.

### 8.3 SQL metrics to capture

Enable `shared_preload_libraries=pg_stat_statements`, `track_io_timing=on` and `track_wal_io_timing=on`; create the extension after startup. Use a dedicated monitoring role or privileged local benchmark account. Timing instrumentation can have overhead; keep it consistent across variants.

```sql
-- Storage: aggregate actual leaf partitions, not just the parent.
SELECT pg_size_pretty(SUM(pg_table_size(relid))) AS heap_and_toast,
       pg_size_pretty(SUM(pg_indexes_size(relid))) AS indexes,
       pg_size_pretty(SUM(pg_total_relation_size(relid))) AS total
FROM pg_partition_tree('usage_events') WHERE isleaf;

-- Table and index usage (cumulative / estimated row counts).
SELECT relname, n_live_tup, n_dead_tup, n_tup_ins, seq_scan, idx_scan,
       last_autovacuum, last_autoanalyze
FROM pg_stat_user_tables WHERE relname LIKE 'usage_events%';

SELECT relname, indexrelname, idx_scan, idx_tup_read,
       pg_relation_size(indexrelid) AS index_bytes
FROM pg_stat_user_indexes WHERE relname LIKE 'usage_events%';

-- WAL: cluster-wide cumulative counters; compare interval deltas.
SELECT wal_bytes, wal_records, wal_fpi, wal_buffers_full,
       wal_write, wal_sync, wal_write_time, wal_sync_time, stats_reset
FROM pg_stat_wal;

-- Cache/I/O: shared-buffer misses can still be OS-cache hits.
SELECT blks_hit, blks_read, blk_read_time, blk_write_time,
       xact_commit, xact_rollback
FROM pg_stat_database WHERE datname = current_database();

-- Current waits / contention; sample repeatedly during load.
SELECT pid, wait_event_type, wait_event, pg_blocking_pids(pid) AS blockers
FROM pg_stat_activity
WHERE datname = current_database() AND state = 'active';

-- PostgreSQL 15 checkpoint statistics (view layout changes in later versions).
SELECT checkpoints_timed, checkpoints_req, checkpoint_write_time,
       checkpoint_sync_time, buffers_checkpoint, buffers_backend
FROM pg_stat_bgwriter;

-- Query-level cumulative timing, buffers and WAL.
SELECT queryid, calls, rows, mean_exec_time, total_exec_time,
       shared_blks_hit, shared_blks_read, temp_blks_written, wal_bytes
FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 20;
```

Collect before/after snapshots in separate autocommit statements and use deltas over the interval; avoid global stats resets on shared systems. For WAL/event = delta WAL bytes / newly committed events, isolate other workloads or disclose their contribution. WAL stats are cluster-wide. `pg_stat_statements` does not give API percentiles or complete commit latency. Capture application pool wait, HTTP latency and process CPU/memory; use `iostat -xz 1`, `vmstat 1` and/or host metrics for real I/O. PostgreSQL 16 adds `pg_stat_io`; use PostgreSQL 15-compatible baseline queries and adapt only if running a newer version.

Capture representative plans as the runtime role with explicit tenant filters using `EXPLAIN (ANALYZE, BUFFERS)`. Include WAL and use disposable data for writes. Check partition pruning, scanned rows, filter rechecks, sort operations, shared blocks, temporary spill and actual runtime. Query plan samples do not replace concurrent load tests.

### 8.4 Results template — no measurements yet

| Scenario | Offered rate | Achieved rate | p95 | p99 | Error % | Dropped iterations |
|---|---|---|---|---|---|---|
| Single insert | NOT RUN | — | — | — | — | — |
| Batch 100 | NOT RUN | — | — | — | — | — |
| Small / enterprise listing | NOT RUN | — | — | — | — | — |
| 7-day summary | NOT RUN | — | — | — | — | — |
| Mixed 50M+ | NOT RUN | — | — | — | — | — |
| Noisy neighbor / saturation | NOT RUN | — | — | — | — | — |

Save actual k6 summaries, SQL plans and metrics snapshots to `benchmarks/results/` (small reproducible files, no secrets). README must report actual seed count, seed time, database/index size, measured throughput, latency, errors, observed bottleneck, and experiments not run.

## 9. Growth to 10×: hypotheses and response plan

500M rows, 50,000 peak events/sec and 1,000 read requests/sec are illustrative 10× projections. They need not be achievable on the starting machine. Hash partitions do not increase the primary's hardware capacity. The actual first failure depends on the observed saturation experiment.

| Potential limit | Observable signal | Response |
|---|---|---|
| WAL / disk / checkpoints | WALSync/WALWrite waits, rising fsync time, disk latency, requested checkpoints | Batch writes, minimize indexes, provision SSD IOPS/throughput, tune WAL/checkpoints with evidence |
| Working set exceeds memory | Increased heap/index buffer reads and host I/O | Improve locality, memory/SSD capacity, archive cold history |
| Expensive summary scans | Large-tenant p95, rows scanned, CPU or temp spill | Hourly rollups, carefully chosen covering indexes, query budgets |
| Connection saturation | Pool acquisition p95, waiting clients, 503s | Separate read/write budgets, bounded queues, optimize slow queries |
| Noisy enterprise tenant | Disproportionate per-tenant latency/IO and hot partitions | Per-tenant quotas/fair scheduling; move large tenants to dedicated DB shards |
| Python CPU / validation | Worker CPU saturation while DB has spare capacity | Profile, optimize validation/serialization, add workers within DB budget |
| Retention and maintenance | Table growth, vacuum burden, backup/restore duration | Retention/archival strategy; reconsider time partitioning and global dedup design |

**First-bottleneck hypothesis:** shared primary resources (WAL/disk throughput, CPU or aggregation scans) will constrain mixed load, with pool saturation a secondary symptom. Do not claim which one breaks first until measured. Estimate future WAL bandwidth using measured bytes/event × projected event rate, with caveats for different checkpoint/cache behavior. Estimate storage from actual per-row footprint, not only the 15 GB preliminary model.

### Evolution if justified

```mermaid
flowchart LR
    C[Tenants] --> W[Ingestion API]
    C --> R[Query API]
    W --> Q[Optional durable queue]
    Q --> B[Batch consumers]
    B --> S[(Tenant-sharded PostgreSQL primaries)]
    R --> S
    S --> A[Optional per-shard read replicas / rollups]
    R -. eventual reads .-> A
```

A durable queue can smooth bursts, but does not fix inadequate sustained write capacity. It changes acceptance semantics (durably queued versus persisted), introduces lag and requires replay-safe consumers. Shard using tenant routing with explicit ownership/migration handling; preserve per-tenant event uniqueness. Read replicas add lag and cannot guarantee immediate read-after-write without a consistency mechanism. Rollups must be replay-safe, handle late events and partial bucket boundaries, expose freshness, and be reconcilable from raw events; avoid hot per-event counter updates. Prioritize whichever option addresses measured limits, rather than implementing all of them.

## 10. Testing and delivery

Integration tests use a real PostgreSQL instance and restricted application role. Cover successful writes, validation, atomicity, parallel duplicates and overlapping batches, cross-tenant same IDs, credential failure, tenant-scoped API results with pool reuse, denied direct partition access, rollback, exact UTC aggregation, late arrival, deterministic static pagination and malformed or mismatched cursors. Exercise retry after commit and transient DB failure where feasible. Test on a small isolated fixture database. Use a separate 50M+ benchmark database for load tests.

| Focused phase | Budget |
|---|---:|
| Requirements and design | 30 min |
| Compose, roles and migrations | 60 min |
| Seed generator; start large seed | 45 min |
| API implementation | 90 min |
| Security / correctness tests | 45 min |
| Benchmarks and targeted optimization | 120 min |
| Documentation and clean-run verification | 90 min |
| Total | 480 min |

Use submission days for scheduling machine runs and review; track actual hands-on time and separate elapsed seed/test runtime. If constrained, complete the baseline 50M mixed test before optional variants or rollups. The five-day window is not a mandate for five days of engineering.

### Extra-time priorities

1. Measure unpartitioned vs partitioned and additional index variants on matched datasets; tune only measured bottlenecks.
2. Add robust per-tenant admission control, body/request deadline hardening, credential rotation and full operational telemetry.
3. Add replay-safe incremental rollups if summary scans dominate; document freshness and late-arrival handling.
4. Add backup/restore tests, PITR, primary failover and retention/archival plans.
5. Explore durable queue, replicas or tenant sharding only when baseline limits justify their added complexity.

### Known limitations of this proposal

No implementation or load tests have been executed as part of this design document. Targets, index strategy, pool configuration and storage figures are hypotheses to validate. Baseline has no HA, rate-fairness guarantees, cross-request read snapshot, payload mismatch detection, runtime retention or billing semantics. The design explicitly favors simplicity, tenant isolation and durability over maximum theoretical throughput.

## 11. Technical references

- [PostgreSQL 15: Declarative partitioning and unique-constraint limitations](https://www.postgresql.org/docs/15/ddl-partitioning.html)
- [PostgreSQL 15: BRIN indexes](https://www.postgresql.org/docs/15/brin-intro.html)
- [PostgreSQL 15: Monitoring statistics](https://www.postgresql.org/docs/15/monitoring-stats.html)
- [PostgreSQL 15: pg_stat_statements](https://www.postgresql.org/docs/15/pgstatstatements.html)
- [Psycopg 3: Connection pools](https://www.psycopg.org/psycopg3/docs/advanced/pool.html)
