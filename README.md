# Usage Metering Service

FastAPI records usage events in PostgreSQL and lets tenants list and aggregate their own usage. The API validates the `X-API-Key` header and uses the authenticated tenant ID for all event queries.

## Local setup

Install Python 3.14, Make, and Docker with a Compose plugin that supports `up --wait`. In the repository root, set these values in `.env` to use Compose's local database:

```dotenv
POSTGRES_PORT=15432
DATABASE_URL=postgresql://postgres:postgres@127.0.0.1:15432/usage_metering
```

With Docker running:

```bash
make start
```

Using host port 15432 avoids collisions with a PostgreSQL instance listening locally on 5432. If you choose another host port, set the same port in `POSTGRES_PORT` and `DATABASE_URL`. Shell exports take precedence over `.env`, so clear any stale exports for those variables before starting. For migrations, use a login that owns the existing tables or can create them on a fresh database.

Make creates or reuses `.venv`. To change the API port or worker count, run `make start PORT=8001 WORKERS=2`. `DB_WAIT_TIMEOUT` defaults to 60 seconds for each readiness check. Open `http://127.0.0.1:8000/docs` to explore the API and use `curl -fsS http://127.0.0.1:8000/health/ready` to check its database connection. Event endpoints require the key for an active tenant whose SHA-256 digest is stored in `tenants.api_key_hash`.

## Development commands

| Command | Purpose |
| --- | --- |
| `make setup` | Create or reuse `.venv` and install the app and test dependencies. |
| `make up` | Start Docker Compose services and wait for PostgreSQL health. |
| `make migrate` | Wait for the database in `DATABASE_URL` and apply pending migrations safely, including on reruns. |
| `make run` | Run Uvicorn in the foreground against the configured database. |
| `make start` | Run setup, startup, migration, and Uvicorn in order. |
| `make stop` | Stop Docker services and preserve persistent data. |
| `make restart` | Restart Docker services, wait for PostgreSQL, apply migrations, and start Uvicorn. Stop any foreground Uvicorn process with Ctrl+C first. |
| `make logs` | Show recent Docker Compose logs. |
| `make test` | Run the automated tests on disposable PostgreSQL databases. |
| `make seed EVENTS=1000000` | Populate a local database with the requested number of synthetic events. |
| `make help` | List commands and overrides. |

`make migrate` also works with an existing PostgreSQL 15+ instance. Point `DATABASE_URL` at the target database and run the command. The runner can adopt the existing baseline tables and checks migration history before applying SQL.

## Tests

```bash
TEST_ADMIN_DATABASE_URL='postgresql://postgres:postgres@127.0.0.1:15432/postgres' make test
```

The test connection uses the `postgres` maintenance database and must be able to create databases. Tests create and clean up only their own uniquely named databases. See [architecture.md](architecture.md) for the request flow and tenant isolation model.

## Seed local data

Run `make seed EVENTS=1000000` with `DATABASE_URL` pointing at a local development or benchmark database. The seed writes events in committed batches across 10,000 synthetic tenants, with a 90-day UTC window ending on January 1, 2026. It uses the `usage-metering-local-seed-v1-` tenant-name prefix. Seeded tenant hashes are synthetic and the script does not issue API keys.

Rerunning the same count fills in missing events. A larger count adds events and a smaller count preserves previously inserted rows. The script analyzes the table after seeding. For reproducible alternate streams, run `.venv/bin/python -m scripts.seed --help` for seed and anchor options.

## API performance benchmarks

Install [k6](https://grafana.com/docs/k6/latest/set-up/install-k6/) on the load-generator host and run `make setup` if you need the Python environment. Start the API against the PostgreSQL database you want to measure. Run Uvicorn with `BENCHMARK_TIMINGS=1` in the benchmark environment to include application, pool, and database round-trip timings.

```bash
# Terminal 1, with DATABASE_URL targeting the benchmark database
BENCHMARK_TIMINGS=1 make run

# Terminal 2, with the same DATABASE_URL
make benchmark-tenants   # Once, if you need new dedicated tenant accounts
make benchmark-smoke
```

Use `TENANTS_FILE` to select an existing owner-only JSON credential file. The default is the ignored `benchmarks/tenants.local.json`. Supply three nonempty arrays named `enterprise`, `medium`, and `small` containing API key strings for distinct, active tenants. Keep this file outside shared artifacts. `make benchmark-tenants` creates 2 enterprise, 6 medium, and 20 small accounts with new credentials and refuses to overwrite an existing file. It creates tenant accounts only. All workload events are sent through the API. The harness verifies every key with an authenticated GET before starting the measured workload and records how many tenants returned a nonempty page for the listing window. The weighted workload assigns 30% of requests to enterprise, 40% to medium and 30% to small tenants, choosing randomly within each cohort. The noisy workload sends all writes to the first enterprise tenant and all reads to small tenants.

The Compose server already preloads `pg_stat_statements` and tracks I/O and WAL I/O. Check `make db-metrics` for extension availability. On a dedicated database that already preloads the module, a database administrator can install the per-database extension with `CREATE EXTENSION IF NOT EXISTS pg_stat_statements;`. Use a monitoring login with access to the usage tables for plans and `pg_read_all_stats` or equivalent visibility for statements and waits. The commands record available statistics and retain missing timing information as unavailable.

| Command | Workload or action |
| --- | --- |
| `make benchmark-smoke` | One iteration per case. Exercises single ingestion, batches of 10, 100 and 500, concurrent duplicates, date-filtered small-tenant reads during enterprise writes, and summaries over every supported requested range. |
| `make benchmark-write BATCH_SIZE=1` | Single-event ingestion. Use 10, 100, or 500 for batch ingestion. |
| `make benchmark-read READ_SCENARIO=mix` | Date-filtered listing and summaries. Alternatives are `list` or `summary-1`, `summary-7`, `summary-30`, and `summary-90` within the server's configured limit. |
| `make benchmark-event-listing BATCH_SIZE=500` | Runs the staged progression with writes and date-filtered event listing. Read traffic always uses `GET /v1/events`. Captures listing, cursor, and insert plans and labels the run `event-listing`. |
| `make benchmark-mixed` | Concurrent weighted reads and writes. |
| `make benchmark-duplicate` | One pair of concurrent requests per iteration, sharing a tenant and UUID within each pair. |
| `make benchmark-noisy` | An enterprise writer with concurrent small-tenant readers. |
| `make benchmark` | Warm-up through high by default. Use `WORKLOAD=write\|read\|mixed\|noisy\|duplicate` to select the stage workload and `INCLUDE_STRESS=1` to add stress explicitly. |
| `make benchmark-stress ESTIMATE_ONLY=1` | Calculate growth and check available disk without sending load. Drop `ESTIMATE_ONLY=1` to explicitly run the stress stage. |
| `make db-metrics` / `make db-monitor` | Emit one JSON snapshot or stream samples as JSON lines until interrupted. |
| `make explain` | Capture plans using the first enterprise credential. `EXPLAIN_WRITES=1` executes insert diagnostics in a transaction that always rolls back. |
| `make benchmark-report RUN_DIR=benchmarks/results/<run>` | Rebuild `summary.md` and `api-summary.json` for a selected run. Omit the path to select the latest manifest. |

| Stage | Target events/sec | Target read RPS | Default duration |
| --- | ---: | ---: | ---: |
| Warm-up | 100 | 10 | 30s |
| Low | 500 | 25 | 60s |
| Medium | 1,000 | 50 | 60s |
| High | 5,000 | 100 | 60s |
| Stress | 10,000 | 200 | 15s |

`make benchmark-event-listing` uses the same rates and durations. Enable stress explicitly with `INCLUDE_STRESS=1`. For a single read-only listing run, use `make benchmark-read READ_SCENARIO=list SKIP_EXPLAIN=1`.

- `BASE_URL` defaults to `http://127.0.0.1:8000` and follows Make's `PORT` when set. `BATCH_SIZE` defaults to 10. `WRITE_RPS` counts input events per second and `READ_RPS` counts requests per second. Write-only, read-only, mixed, duplicate and noisy one-stage runs default to 30s and use 100 events/sec and 10 read RPS where applicable.
- `DURATION` changes the default stage length. `WARMUP_DURATION`, `LOW_DURATION`, `MEDIUM_DURATION`, `HIGH_DURATION`, and `STRESS_DURATION` override individual stages. Durations accept seconds or values such as `30s` and `2m`. `CONCURRENCY` caps k6 VUs per active stream and defaults to 32. Increase this explicitly if iteration drops and generator resource metrics indicate VU capacity limited the workload. `MONITOR_INTERVAL` defaults to 5 seconds.
- `READ_END` fixes the exclusive UTC upper bound. Its default covers the scheduled run plus a five-minute lead for startup. `LIST_DAYS` defaults to 7 and `PAGE_SIZE` to 100, within the configured server limits. `READ_MAX_DAYS` mirrors the target server's limit if it differs from the runner's. `WRITE_HISTORY_DAYS=90` distributes synthetic timestamps over the 90 days before `READ_END`. By default, writes use the current time. Listing accounts for half of mixed read arrivals, with the remaining half shared among 1-, 7-, 30- and 90-day summaries supported by the API.
- `POSTGRES_CONTAINER` defaults to `usage-metering-db`. The runner records Docker CPU, memory, block I/O and network I/O, plus free space on the PostgreSQL data and report filesystems. Set `PG_DISK_AVAILABLE_BYTES` for the stress check if the target database filesystem cannot be sampled through Docker. Verify that `DATABASE_URL`, `BASE_URL`, and `POSTGRES_CONTAINER` refer to the same benchmark environment.
- `RESULTS_DIR` changes the output root. The default is ignored by Git. `K6` can select an installed executable. `SKIP_EXPLAIN=1` skips post-load plan capture for repeated warm-up or prefill runs. `REQUEST_TIMEOUT` defaults to 10 seconds.
- Report thresholds default to write p95 of 100 ms, read p95 of 250 ms and HTTP errors of 1%. Set `WRITE_P95_LIMIT_MS`, `READ_P95_LIMIT_MS`, and `ERROR_LIMIT_PERCENT` to your service objectives. A plateau is flagged when the configured arrival rate rises by at least 10% across adjacent comparable stages and successful throughput increases by at most 5%.

### Artifacts and interpretation

Each run produces a UTC timestamped directory with the manifest and environment, dataset estimates and partition sizes, an allowlisted PostgreSQL configuration, database and infrastructure JSON Lines, compressed k6 CSVs, and the generated Markdown and JSON summaries. The server settings and VM observations are captured without exporting connection settings or SQL text from `pg_stat_statements`. The monitor starts before k6, takes a final sample when the load ends, and shuts down on completion, failure, Ctrl+C, or SIGTERM.

- **Offered throughput** is the configured arrival rate. Batching converts that event rate to arrivals using events per request. A duplicate iteration consumes two scheduled event attempts and sends two HTTP requests in parallel. The report includes events actually attempted, estimated unsent events from dropped iterations, and HTTP-acknowledged inserts and duplicates. All rates use the configured stage duration. Short stages can see an extra scheduler arrival around the end boundary. A timed-out response can leave an insert committed without an acknowledgment.
- **API latency** uses k6 HTTP request duration, including minimum, average, p50, p95, p99 and maximum. Percentiles in the generated report use nearest-rank 0.1 ms bins. HTTP errors include every response other than 200 and transport failures under status 0. Endpoint metrics are broken down by operation, batch or range, tenant cohort, and scenario. Read rates in the summary count HTTP 200 responses.
- **Application timings** come from opt-in response headers. Pool acquisition measures time awaiting a connection, and utilization samples in-use connections relative to that worker's configured pool maximum following acquisition. The database round-trip includes the authentication and endpoint statements, driver and network time, and the write's implicit commit. PostgreSQL statement execution timing comes from interval deltas in `pg_stat_statements`. WAL write/sync timing gives cluster-level context. Current autocommit behavior provides no separately attributable per-request commit duration.
- **PostgreSQL rates** are counter differences divided by actual elapsed sampling time. Cumulative statistics have no valid rates at the first sample or across a reset. Dataset rows come from live-tuple statistics and may lag writes. Current connections, lock waits, tuple estimates and disk sizes are snapshots. Database reads, writes, transactions, locks and spills are reported separately from cluster-wide WAL, connection saturation and checkpoints. On the primary, the report measures WAL bytes using insert-position differences, which include WAL page overhead and reflect writes before backends flush statistics. Stage WAL is allocated using the overlap of stage and sample intervals. The report also gives the WAL delta across the full monitoring window. WAL bytes per acknowledged insert can include unrelated cluster activity. The measured WAL and Docker CPU for short stages depend on sample alignment. Docker CPU reports 100% per core. Compare app timings, statement execution, waits, scans, WAL and CPU before drawing bottleneck conclusions.
- **Plans** reuse the repository's SQL and capture partition pruning, index selection, sorts, rows scanned, execution time and shared blocks. Date-range, cursor and aggregate plans execute with `EXPLAIN (ANALYZE, BUFFERS, WAL)` after the workload. Insert plans default to planning only. The optional analyzed insert diagnostics roll back all rows and still generate WAL, so they run after monitoring ends. Cursor diagnostics use a real row at the requested page boundary when available; sparse histories use a synthetic keyset position annotated in `plans.json`.

### Benchmark against 50 million events

Use a dedicated database with the 50 million events already loaded and real credentials for representative tenants with matching event histories. `make db-metrics` reports the estimated size before starting. Confirm the loaded count from the dataset manifest or ingest acknowledgments. The legacy local seed has synthetic key hashes and does not issue API keys. Fresh benchmark credentials apply only to new tenants; an existing 50-million-row database with freshly provisioned tenants measures background database size until those tenants have history through the API. The preflight coverage in `benchmark.json` helps detect this mismatch.

For an empty benchmark database, these optional commands estimate and then offer up to approximately 50 million new events through the API. Choose `READ_END` to match the history you want to measure. At 5,000 events/sec the write pass takes roughly 2 hours 47 minutes. Confirm headroom in `growth-estimate.json` and first measure sustainable write throughput with a short run. Use the reported insert count to size any additional passes.

```bash
export TENANTS_FILE="$PWD/benchmarks/tenants.local.json"
export READ_END=2026-01-01T00:00:00Z
make benchmark-tenants
make benchmark-smoke
make benchmark-write BATCH_SIZE=500 WRITE_RPS=5000 DURATION=30s WRITE_HISTORY_DAYS=90 SKIP_EXPLAIN=1
make benchmark-write BATCH_SIZE=500 WRITE_RPS=5000 DURATION=10000s WRITE_HISTORY_DAYS=90 ESTIMATE_ONLY=1
# Run when you intentionally want the long API prefill.
make benchmark-write BATCH_SIZE=500 WRITE_RPS=5000 DURATION=10000s WRITE_HISTORY_DAYS=90 SKIP_EXPLAIN=1
```

Once the target dataset and matching keys are ready, pin the read window, run the smoke test, and measure the progression. Prefer a fresh copy of the same starting dataset when comparing write-heavy runs. The commands below add synthetic rows. For read-only latency on the same dataset, use `WORKLOAD=read`.

```bash
export TENANTS_FILE=/absolute/path/to/benchmark-tenant-keys.json
export BASE_URL=http://127.0.0.1:8000
export READ_END=2026-01-01T00:00:00Z  # Use your dataset's exclusive UTC end.
make db-metrics
make benchmark-smoke WRITE_HISTORY_DAYS=90
make benchmark WORKLOAD=mixed BATCH_SIZE=100 CONCURRENCY=64 WRITE_HISTORY_DAYS=90
for batch in 1 10 100 500; do
  make benchmark-write BATCH_SIZE="$batch" WRITE_RPS=1000 DURATION=30s CONCURRENCY=64 WRITE_HISTORY_DAYS=90
done
make benchmark-read READ_RPS=50 DURATION=60s
make benchmark-duplicate WRITE_RPS=500 DURATION=30s CONCURRENCY=64 WRITE_HISTORY_DAYS=90
make benchmark-noisy BATCH_SIZE=100 WRITE_RPS=5000 READ_RPS=100 DURATION=60s CONCURRENCY=64 WRITE_HISTORY_DAYS=90
make explain EXPLAIN_WRITES=1

# Inspect the growth estimate before explicitly scheduling the short stress stage.
make benchmark-stress ESTIMATE_ONLY=1 BATCH_SIZE=100 STRESS_DURATION=15s
make benchmark-stress BATCH_SIZE=100 STRESS_DURATION=15s CONCURRENCY=64 WRITE_HISTORY_DAYS=90
```

A stress estimate uses recent table and index bytes per live tuple when those statistics are representative, a minimum of 1 KiB per new event, a WAL allowance of three times estimated relation growth, and disk reserve. A stress run checks free space for both PostgreSQL and report output. Estimates are planning figures. The commands leave Colima resources and PostgreSQL durability settings as configured.

### Verified smoke run

On December 11, 2026, the API and k6 v1.6.1 ran on macOS ARM64, with PostgreSQL 15.20 in Colima configured for 2 CPU cores, 4 GiB RAM, and a 100 GiB disk. The five-second smoke run against a dedicated small database returned HTTP 200 for all 12 requests. It acknowledged 622 inserts and one duplicate with zero dropped iterations. Write p95 was 24.1 ms, read p95 was 17.1 ms, and overall p99 was 24.1 ms. An exact row-count check confirmed 622 new rows after the analyzed insert plans rolled back. A low-rate four-stage run verified the progression and reporting workflow. The 50-million-event run and stress load remain pending.
