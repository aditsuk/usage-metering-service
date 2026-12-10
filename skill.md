---
name: usage-metering-service
description: Implement, test, review and benchmark the multi-tenant usage metering backend using Python, FastAPI and PostgreSQL 15+. Use for changes to API contracts, storage, authentication, ingestion, queries, seed data, performance and documentation.
---

# Usage Metering Service — Engineering Skill

## 1. Mission and source of truth

Build a small, reliable, reproducible backend for a multi-tenant SaaS usage-metering take-home assignment. The service must record events, allow tenants to query only their own usage, contain at least 50 million seeded events across many tenants, and demonstrate concurrent read/write performance with real evidence.

- Read `architecture.md` before making architectural or contract changes. It is the design baseline, not proof of implementation.
- The assignment has a 6–8 hour focused-work budget and a five-day submission window. Prefer finished, tested essentials over speculative infrastructure.
- Use AI assistance to implement and review, not to invent test results. Every decision must be understandable and defensible by the author.
- When a requested change conflicts with the architecture, explain the trade-off and update the design documentation alongside the code. Do not silently introduce new dependencies or change public semantics.

## 2. Required stack and constraints

| Area | Choice |
|---|---|
| Runtime | Python 3.12 |
| HTTP API | FastAPI, Pydantic v2, Uvicorn |
| Database | PostgreSQL 15, compatible with 15+ |
| Driver | Psycopg 3 and psycopg_pool async pool |
| Data access | Explicit parameterized SQL; no ORM required |
| Migrations | Ordered SQL migrations and a simple migration runner |
| Test suite | pytest, HTTPX, real PostgreSQL integration tests |
| Load testing | k6 for HTTP; pgbench or a small SQL harness for DB-only tests |
| Packaging | Docker Compose, Makefile, pinned dependencies |
| Metrics | Structured logs, pg_stat_statements, PostgreSQL statistics, k6 outputs |

Do not add Kafka, Redis, Celery, Elasticsearch, Kubernetes, a second database, or a frontend to the baseline. Consider them only if measured constraints justify them. Do not use an in-memory queue to acknowledge durable writes.

## 3. Repository layout and boundaries

```text
usage-metering-service/
  skill.md
  architecture.md
  README.md
  app/
    main.py              # app factory, lifespan, router registration
    config.py            # validated environment settings
    database.py          # async pools, transaction helpers
    auth.py              # authenticate API key and derive tenant context
    schemas.py           # Pydantic contracts
    api/
      events.py
      usage.py
      health.py
    services/
      usage_service.py   # orchestration and domain rules
    repositories/
      tenants.py
      events.py          # parameterized SQL, no HTTP concerns
  migrations/
    001_schema.sql
    002_indexes.sql
    003_security.sql
  scripts/
    migrate.py
    seed.py
    db_metrics.sql
    explain.sql
  tests/
  benchmarks/
    mixed.js
    results/
  Dockerfile
  docker-compose.yml
  Makefile
  pyproject.toml
  .env.example
  .gitignore
```

Keep layers thin. Repositories do not commit or create nested transactions; the service or transaction helper owns transaction boundaries. Reuse the same batch ingestion path for one event. Avoid generic repository frameworks, dependency injection containers and abstractions without a concrete need.

## 4. Non-negotiable correctness rules

1. The authenticated tenant ID is authoritative. Never accept a client-selected tenant ID for an event or query. Forbid unexpected fields on request models.
2. The uniqueness key is `(tenant_id, event_id)`. Clients supply and reuse a UUID for each logical event. PostgreSQL enforces uniqueness atomically; do not implement a SELECT-then-INSERT deduplication race.
3. Use `INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING`. First committed payload wins. A repeated ID with a different payload is ignored by the baseline; document this explicitly. An event is immutable.
4. A successful write response means the entire transaction has committed. A timeout or disconnected response can have an ambiguous outcome; retrying the same IDs must remain safe.
5. Validate an entire batch before insertion. Reject invalid batches without partial persistence. Counts must distinguish submitted, inserted and duplicate events, including repeated IDs within a batch. Do not count duplicates as successfully inserted.
6. Keep `fsync`, `synchronous_commit` and `full_page_writes` enabled for runtime and recorded benchmarks. Do not use unlogged tables for accepted events.
7. Represent quantities as nonnegative integers within signed BIGINT range; do not add unlike event types or use floating-point units. Return exact sums (decimal string on the wire for potentially large totals).
8. Require offset-aware timestamps; normalize to UTC. Use half-open `[from, to)` query ranges. Accept late historical events. Reject timestamps more than five minutes ahead of server time.
9. Use deterministic keyset pagination with `(occurred_at DESC, event_id DESC)`. Cursors encode and validate the tenant and query filters; do not promise a stable snapshot across HTTP requests.
10. Raw events are the source of truth. Do not introduce eventually consistent summaries without explicitly changing the API contract and testing reconciliation.

## 5. Security and database access

- Use `X-API-Key: <opaque API key>`. Provision high-entropy keys (at least 256 random bits) through a local setup or seed tool. Store SHA-256 digests of generated random keys. Never log keys, credential headers or arbitrary metadata.
- Reject missing, invalid and inactive keys with a generic `401`. The key lookup uses the tenants table; tenant event access starts only after authentication. TLS is required for a real deployment.
- Separate migration and seed credentials from the runtime role. Use a non-owner, non-superuser runtime login. Grant execution of the authentication lookup function and SELECT and INSERT on the event parent table. Deny direct access to tenant records and child partitions.
- Keep tenant identity in request-local application state. Bind the authenticated tenant ID to every insert and to explicit `tenant_id = %s` read predicates. The API enforces tenant isolation with PostgreSQL row-level security disabled.
- Test cross-tenant API access, rollback and pool reuse with the real runtime role. Direct use of runtime credentials can access all tenants through the parent table, so restrict those credentials to the API.
- Use Psycopg `%s` placeholders for values and `psycopg.sql` for dynamic identifiers. Never interpolate request data into SQL. Map sort/granularity options to fixed allowlisted SQL fragments.
- Bound request size at the ASGI layer or ingress (2 MiB initial cap), batch size (500), metadata (2 KiB UTF-8 serialized), page size (200), query range (90 days), pool waits and SQL execution time. Check streamed request bytes, not only Content-Length. These are adjustable design defaults.
- Return generic errors; no SQL strings, stack traces, secrets or unrelated tenant data in HTTP responses.

## 6. Python implementation rules

- Use `async def` for request paths with asynchronous database I/O. Avoid synchronous network/database calls on the event loop.
- Open and close async pools through FastAPI lifespan. Run each event operation as a single autocommitted SQL statement. Use explicit transactions for operations that require multiple writes to commit atomically.
- Each process owns its pool; do not share a connection between concurrent requests. Configure total connection budget as workers × pool size.
- Start with two Uvicorn workers, pool min 2/max 10 each, max waiting 100 per worker, pool timeout 2s, statement timeout 5s and lock timeout 2s. Tune only with evidence. Map transient DB failures and pool saturation to retryable `503` and optionally `Retry-After`.
- For bulk ingestion use one set-based SQL operation per request (e.g. multi-row VALUES using safe placeholders or typed UNNEST). Bind JSONB using Psycopg's Jsonb adapter. Order rows consistently by event ID while preserving first occurrence among repeated IDs to reduce overlapping-batch deadlock risk. If a deadlock occurs, rollback and return retryable failure or use a small bounded whole-transaction retry.
- Use typed Pydantic models, type hints, focused functions, meaningful names and structured logs. Avoid premature optimization and unnecessary classes.
- Use validated environment variables for DSNs, timeouts and pool sizes. Provide `.env.example` with placeholders only. Pin actual tested package versions; do not invent a lock file.

## 7. PostgreSQL performance rules

- Use append-only events, 16 hash partitions by tenant ID as a starting hypothesis, and two B-tree indexes: unique `(tenant_id, event_id)` and `(tenant_id, occurred_at DESC, event_id DESC)`.
- The first index ensures correctness; the second serves tenant/time reads and ordered pagination. Do not create redundant single-column indexes, a JSONB GIN index, or an event-type index without measurements.
- BRIN is an experiment for time-range scans, not an automatic replacement for a tenant-specific ordered B-tree. Check physical correlation in `pg_stats`; late events and interleaved tenants can reduce its value.
- Keep direct SQL aggregation initially. Add pre-aggregation only after large-tenant summary tests show a material problem; avoid synchronous per-event counter hotspots.
- Run `EXPLAIN (ANALYZE, BUFFERS)` for representative queries using the runtime role, explicit tenant filters and realistic time ranges. Include `WAL` when evaluating writes. `EXPLAIN ANALYZE` executes its statement. Benchmark writes only on disposable data.
- Monitor partition sizes, index sizes/usage, WAL bytes per committed event, cache behavior, waits, checkpoint pressure, CPU, disk I/O, pool waits and application latency. Use interval deltas for cumulative statistics. Do not infer physical disk I/O from PostgreSQL buffer misses alone.
- Do not claim that 16 partitions, UUIDv7, reduced fillfactor, extra indexes or tuning values are faster until benchmarked.

## 8. Dataset and benchmark protocol

- Seed at least 50,000,000 committed rows across 10,000 tenants. Use a fixed seed and configurable anchor timestamp. Proposed groups: 10 enterprise tenants / 15M events; 990 mid-size / 20M; 9,000 small / 15M.
- Include multiple event types, varied integer quantities, business-hour/recent-data skew, small realistic metadata and late arrivals. Interleave tenant writes and predominantly order by ingestion time to avoid artificially favorable BRIN results. Describe the generation model and limitations.
- Use set-based SQL or streaming COPY in bounded chunks with separate seed credentials; never loop through 50M HTTP requests or load all events into Python memory. Run a small seed first. Build optional secondary indexes after the initial bulk load if desired, but ensure all runtime constraints/indexes are active before the benchmark. Run VACUUM/ANALYZE on leaves and ANALYZE on the parent; verify the exact count.
- Load test fresh unique events plus a distinct duplicate/retry scenario. Use arrival-rate HTTP scenarios and report offered versus achieved throughput and dropped iterations. Exercise small, mid and enterprise tenants, recent listing, summary ranges and concurrent reads/writes.
- Starting goals (not achieved results): 5,000 committed new events/s, 100 read requests/s, write p95 <200 ms (100-event batch), listing p95 <100 ms, 7-day summary p95 <500 ms, unexpected errors <0.1%. Burst target 10,000 events/s. Report actual results even if below target.
- Compare primary key only versus primary key + composite B-tree; optionally test BRIN and combined indexes. Use equivalent starting datasets, same durability settings, workload and warm-up conditions. Record hardware, software versions, duration, batch size, read mix, data growth and cache state.
- Distinguish API end-to-end latency from database statement latency. Do not interpret average SQL timing as p95 or p99. Capture measured new events from committed results, not attempted events.
- Never fabricate benchmark logs, row counts, query plans or performance claims. Mark any unexecuted scenario as NOT RUN and any hypothesis as such.

## 9. Test requirements

Use a separate small test database with the real migrations and runtime role. At minimum cover:

- Valid single/batch inserts, empty or oversized batch, invalid quantity/type/time/metadata, batch atomicity.
- Repeated IDs within a batch, simultaneous retries, overlapping batches, same ID across tenants, first-payload-wins semantics, retry after a committed write.
- Missing, invalid and inactive API keys, rejected tenant overrides, cross-tenant list and summary requests, denied direct partition access, and alternating tenants over a reused pool connection.
- Exact summary quantities/counts by UTC bucket and type; late arrivals, half-open time boundaries, large totals, empty ranges.
- Pagination with equal timestamps, no duplicates/skips on static data, malformed cursor and mismatched tenant/filter rejection; document concurrent-insert behavior separately.
- Pool/DB failure behavior, health endpoints and clean startup/shutdown. Test induced failures where feasible; explicitly mark untested cases.

## 10. Delivery workflow and definition of done

Suggested 8-hour hands-on budget: design 30m; DB setup 60m; seed generator 45m; API 90m; correctness 45m; benchmarks 120m; README/final checks 90m. Machine-only seeding and benchmark elapsed time should be recorded separately. Start seeding early. If time is short, reduce optional experiments before sacrificing tenant isolation, idempotency or actual mixed-load evidence.

Provide reproducible commands: `make up`, `make migrate`, `make seed EVENTS=1000000`, `make seed EVENTS=50000000`, `make test`, `make metrics`, `make benchmark`. Define whether seeding appends or resets; prefer explicit destructive opt-in and refuse accidental production/test-target seeding. Benchmark scripts must default to a disposable environment.

Before submission:

- [ ] Fresh clone instructions work with documented prerequisites and disk requirements.
- [ ] Required APIs run; all implemented correctness/security tests pass.
- [ ] Exact seeded row count is at least 50 million; tenant/event distribution and actual storage are recorded.
- [ ] Actual concurrent mixed-load results and at least one representative query plan are saved.
- [ ] README explains assumptions, index choice, consistency, limitations, observed bottleneck and 10× projection.
- [ ] Secrets, data dumps, virtualenvs, caches and large unneeded artifacts are excluded from Git.
- [ ] Record what was actually implemented, tested and measured, remaining gaps and extra-time priorities.

When assisting with a change, inspect existing files first, make the smallest coherent change, run appropriate checks, and report the files modified, tests actually executed, results, and unresolved issues. Never present proposed code as deployed or verified.
