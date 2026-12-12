import json
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from app.auth import hash_api_key
from app.repositories import events
from app.schemas import EventInput, Granularity

SETTINGS = """
    SELECT name, setting, unit, source FROM pg_settings
    WHERE name = ANY(%s) ORDER BY name
"""
SETTING_NAMES = """
    server_version max_connections superuser_reserved_connections shared_buffers effective_cache_size
    work_mem maintenance_work_mem temp_file_limit max_worker_processes max_parallel_workers
    max_parallel_workers_per_gather effective_io_concurrency random_page_cost seq_page_cost
    jit autovacuum autovacuum_max_workers autovacuum_naptime autovacuum_vacuum_scale_factor
    autovacuum_analyze_scale_factor checkpoint_timeout checkpoint_completion_target
    max_wal_size min_wal_size wal_buffers wal_level wal_compression wal_sync_method
    fsync synchronous_commit full_page_writes track_io_timing track_wal_io_timing
    track_counts shared_preload_libraries compute_query_id pg_stat_statements.track
    pg_stat_statements.max pg_stat_statements.track_planning enable_partition_pruning
""".split()

DATABASE = """
    SELECT datid, stats_reset, numbackends, xact_commit, xact_rollback, blks_read, blks_hit,
           tup_returned, tup_fetched, tup_inserted, tup_updated, tup_deleted,
           temp_files, temp_bytes, deadlocks, blk_read_time, blk_write_time
    FROM pg_stat_database WHERE datname = current_database()
"""
TABLES = """
    SELECT t.relid, t.schemaname, t.relname, t.seq_scan, t.seq_tup_read, t.idx_scan, t.idx_tup_fetch,
           t.n_tup_ins, t.n_tup_upd, t.n_tup_del, t.n_live_tup, t.n_dead_tup,
           t.last_autovacuum, t.last_autoanalyze, t.autovacuum_count, t.autoanalyze_count,
           i.heap_blks_read, i.heap_blks_hit, i.idx_blks_read, i.idx_blks_hit,
           i.toast_blks_read, i.toast_blks_hit, i.tidx_blks_read, i.tidx_blks_hit
    FROM pg_stat_user_tables t JOIN pg_statio_user_tables i USING (relid)
"""
INDEXES = """
    SELECT t.indexrelid, t.relid, t.schemaname, t.relname, t.indexrelname,
           t.idx_scan, t.idx_tup_read, t.idx_tup_fetch, i.idx_blks_read, i.idx_blks_hit
    FROM pg_stat_user_indexes t JOIN pg_statio_user_indexes i USING (indexrelid)
"""
STORAGE = """
    SELECT t.relid::oid, t.relid::regclass::text AS partition,
           pg_table_size(t.relid) AS table_bytes,
           pg_indexes_size(t.relid) AS index_bytes,
           pg_total_relation_size(t.relid) AS total_bytes,
           coalesce(s.n_live_tup, 0) AS estimated_live_rows, c.reltuples AS analyze_estimate
    FROM pg_partition_tree('public.usage_events') t JOIN pg_class c ON c.oid = t.relid
    LEFT JOIN pg_stat_user_tables s ON s.relid = t.relid
    WHERE t.isleaf ORDER BY partition
"""
ACTIVITY = """
    SELECT backend_type, state, wait_event_type, wait_event, count(*) AS connections
    FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()
    GROUP BY 1, 2, 3, 4
"""
STATEMENTS = """
    SELECT userid, queryid, toplevel, calls, total_exec_time, rows, shared_blks_hit,
           shared_blks_read, temp_blks_read, temp_blks_written, wal_bytes,
           CASE
             WHEN ltrim(query) LIKE 'INSERT INTO public.usage_events%' THEN 'ingest'
             WHEN ltrim(query) LIKE 'SELECT date_trunc(%, occurred_at, %' THEN 'usage-summary'
             WHEN ltrim(query) LIKE 'SELECT event_id, occurred_at, ingested_at, quantity, event_type, metadata%'
               THEN 'list-events'
             WHEN ltrim(query) LIKE 'SELECT id, api_key_hash, is_active FROM public.tenants%' THEN 'authenticate'
             ELSE 'other'
           END AS operation
    FROM {}.pg_stat_statements
    WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) AND queryid IS NOT NULL
"""

DATABASE_COUNTERS = """
    xact_commit xact_rollback blks_read blks_hit tup_returned tup_fetched tup_inserted tup_updated
    tup_deleted temp_files temp_bytes deadlocks blk_read_time blk_write_time
""".split()
TABLE_COUNTERS = """
    seq_scan seq_tup_read idx_scan idx_tup_fetch n_tup_ins n_tup_upd n_tup_del autovacuum_count
    autoanalyze_count heap_blks_read heap_blks_hit idx_blks_read idx_blks_hit toast_blks_read
    toast_blks_hit tidx_blks_read tidx_blks_hit
""".split()
INDEX_COUNTERS = "idx_scan idx_tup_read idx_tup_fetch idx_blks_read idx_blks_hit".split()
WAL_COUNTERS = "wal_records wal_fpi wal_bytes wal_buffers_full wal_write wal_sync wal_write_time wal_sync_time".split()
WAL = """
    SELECT *, CASE WHEN NOT pg_is_in_recovery() THEN pg_current_wal_insert_lsn() - '0/0'::pg_lsn END
        AS insert_position_bytes
    FROM pg_stat_wal
"""
CHECKPOINT_COUNTERS = """
    checkpoints_timed checkpoints_req checkpoint_write_time checkpoint_sync_time buffers_checkpoint
    buffers_clean maxwritten_clean buffers_backend buffers_backend_fsync buffers_alloc
""".split()
STATEMENT_COUNTERS = """
    calls total_exec_time rows shared_blks_hit shared_blks_read temp_blks_read temp_blks_written wal_bytes
""".split()


def connect(dsn):
    return psycopg.connect(dsn, row_factory=dict_row, autocommit=True, connect_timeout=5,
                           application_name="usage-metering-benchmark-monitor",
                           options="-c statement_timeout=3000 -c lock_timeout=1000 -c timezone=UTC")


def rows(connection, query, params=None):
    return connection.execute(query, params).fetchall()


def one(connection, query, params=None):
    return connection.execute(query, params).fetchone()


def dataset(connection, storage=None):
    partitions = storage if storage is not None else rows(connection, STORAGE)
    totals = {key: sum(row[key] for row in partitions)
              for key in ("table_bytes", "index_bytes", "total_bytes", "estimated_live_rows")}
    totals["database_bytes"] = one(connection, "SELECT pg_database_size(current_database()) AS bytes")["bytes"]
    return {**totals, "partitions": partitions, "row_count_method": "pg_stat_user_tables.n_live_tup estimate"}


def changes(new, old, fields):
    if old is None or new.get("stats_reset") != old.get("stats_reset"):
        return {}
    change = {}
    for name in fields:
        before, after = old.get(name), new.get(name)
        if before is not None and after is not None and after >= before:
            change[name] = float(after - before)
    return change


def add_rates(row, previous, fields, elapsed):
    delta = changes(row, previous, fields)
    return {**row, "delta": delta, "per_second": {key: val / elapsed for key, val in delta.items()}}


def indexed_rates(current, previous, key, fields, elapsed):
    old = {row[key]: row for row in previous}
    return [add_rates(row, old.get(row[key]), fields, elapsed) for row in current]


class Monitor:
    def __init__(self, connection):
        self.connection = connection
        self.previous = None
        self.last = 0
        self.max_connections = int(one(connection, "SHOW max_connections")["max_connections"])
        extension = one(connection, """
            SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace
            WHERE e.extname = 'pg_stat_statements'
        """)
        self.statement_schema = sql.Identifier(extension["nspname"]) if extension else None

    def statements(self):
        if self.statement_schema is None:
            return {"status": "extension unavailable", "rows": []}
        schema = self.statement_schema
        try:
            info = one(self.connection, sql.SQL("SELECT * FROM {}.pg_stat_statements_info").format(schema))
            return {"status": "available", **info,
                    "rows": rows(self.connection, sql.SQL(STATEMENTS).format(schema))}
        except psycopg.Error as exc:
            return {"status": exc.sqlstate or type(exc).__name__, "rows": []}

    def sample(self):
        now = time.monotonic()
        wall = time.time()
        c = self.connection
        current = {
            "database": one(c, DATABASE),
            "tables": rows(c, TABLES),
            "indexes": rows(c, INDEXES),
            "wal": one(c, WAL),
            "checkpoints": one(c, "SELECT * FROM pg_stat_bgwriter"),
            "statements": self.statements(),
        }
        activity = rows(c, ACTIVITY)
        cluster_clients = one(c, "SELECT count(*) AS count FROM pg_stat_activity WHERE backend_type = 'client backend'")["count"]
        locks = one(c, """
            SELECT count(*) FILTER (WHERE NOT granted) AS ungranted
            FROM pg_locks WHERE NOT granted
            AND pid IN (SELECT pid FROM pg_stat_activity WHERE datname = current_database())
        """)["ungranted"]
        vacuum = rows(c, """
            SELECT relid::regclass::text AS relation, phase, heap_blks_total, heap_blks_scanned,
                   heap_blks_vacuumed, index_vacuum_count, num_dead_tuples
            FROM pg_stat_progress_vacuum WHERE datname = current_database()
        """)
        elapsed = now - self.last if self.previous is not None else 1
        previous = self.previous or {}
        self.previous, self.last = current, now

        database = add_rates(current["database"], previous.get("database"), DATABASE_COUNTERS, elapsed)
        delta = database["delta"]
        accesses = delta.get("blks_hit", 0) + delta.get("blks_read", 0)
        database["shared_buffer_hit_ratio"] = delta["blks_hit"] / accesses if accesses and "blks_hit" in delta and "blks_read" in delta else None
        valid_database_epoch = bool(previous) and current["database"]["stats_reset"] == previous["database"]["stats_reset"]
        tables = indexed_rates(current["tables"], previous.get("tables", []) if valid_database_epoch else [],
                               "relid", TABLE_COUNTERS, elapsed)
        indexes = indexed_rates(current["indexes"], previous.get("indexes", []) if valid_database_epoch else [],
                                "indexrelid", INDEX_COUNTERS, elapsed)
        stats = current["statements"]
        old_stats = previous.get("statements", {})
        query_key = lambda row: (row["userid"], row["queryid"], row["toplevel"])
        same_statement_epoch = (
            old_stats.get("status") == stats.get("status") == "available"
            and stats.get("stats_reset") == old_stats.get("stats_reset")
            and stats.get("dealloc") == old_stats.get("dealloc")
        )
        old_rows = {query_key(row): row for row in old_stats["rows"]} if same_statement_epoch else {}
        new_statement = dict.fromkeys(STATEMENT_COUNTERS, 0) if same_statement_epoch else None
        expensive = []
        for row in stats["rows"]:
            diff = changes(row, old_rows.get(query_key(row), new_statement), STATEMENT_COUNTERS)
            if diff.get("calls") and "total_exec_time" in diff:
                expensive.append({
                    "queryid": row["queryid"], "operation": row["operation"], **diff,
                    "mean_exec_ms": diff["total_exec_time"] / diff["calls"],
                    "calls_per_second": diff["calls"] / elapsed,
                })
        expensive.sort(key=lambda row: row["total_exec_time"], reverse=True)

        clients = [row for row in activity if row["backend_type"] == "client backend"]
        wal = add_rates(current["wal"], previous.get("wal"), WAL_COUNTERS, elapsed)
        # The primary insert position reflects WAL immediately, even while idle clients hold unflushed stats.
        previous_wal = previous.get("wal", {})
        position = current["wal"]["insert_position_bytes"]
        old_position = previous_wal.get("insert_position_bytes")
        if position is not None and old_position is not None and position >= old_position:
            advance = int(position - old_position)
            wal["delta"]["insert_position_bytes"] = advance
            wal["per_second"]["insert_position_bytes"] = advance / elapsed
        return {
            "epoch": wall, "interval_seconds": elapsed if previous else None,
            "database": {
                **database,
                "storage": dataset(c),
                "tables": tables, "indexes": indexes,
                "connections": {
                    "total_excluding_monitor": sum(row["connections"] for row in clients),
                    "active": sum(row["connections"] for row in clients if row["state"] == "active"),
                    "idle": sum(row["connections"] for row in clients if row["state"] == "idle"),
                    "idle_in_transaction": sum(row["connections"] for row in clients
                                               if (row["state"] or "").startswith("idle in transaction")),
                    "active_waiting": sum(row["connections"] for row in clients
                                          if row["state"] == "active" and row["wait_event_type"]),
                },
                "wait_events": activity, "ungranted_locks": locks, "vacuum_progress": vacuum,
                "statement_stats_status": stats["status"],
                "expensive_queries_by_total_time": expensive[:15],
                "slowest_queries_by_mean_time": sorted(expensive, key=lambda row: row["mean_exec_ms"], reverse=True)[:15],
                "application_query_stats": [row for row in expensive if row["operation"] != "other"],
            },
            "cluster": {
                "connections": cluster_clients, "max_connections": self.max_connections,
                "connection_utilization": cluster_clients / self.max_connections,
                "wal": wal,
                "checkpoints": add_rates(current["checkpoints"], previous.get("checkpoints"), CHECKPOINT_COUNTERS, elapsed),
            },
        }


class Explain:
    def __init__(self, connection, analyze=True):
        self.connection = connection
        self.prefix = "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) " if analyze else "EXPLAIN (FORMAT JSON) "
        self.plan = None

    async def execute(self, query, params):
        cursor = await self.connection.execute(self.prefix + query, params)
        self.plan = (await cursor.fetchone())[0][0]
        return cursor


async def capture_plans(dsn, tenant_key, stage, target: Path, analyze_writes=False):
    connection = await psycopg.AsyncConnection.connect(
        dsn, autocommit=False, connect_timeout=5, application_name="usage-metering-benchmark-explain",
        options="-c statement_timeout=15000 -c lock_timeout=1000 -c timezone=UTC",
    )
    end = datetime.fromisoformat(stage["read_end"])
    start = end - timedelta(days=stage["list_days"])
    limit = stage["page_size"] + 1
    plans = {}
    async with connection:
        try:
            cursor = await connection.execute(
                "SELECT id FROM public.tenants WHERE api_key_hash = %s AND is_active",
                (hash_api_key(tenant_key),),
            )
            tenant = await cursor.fetchone()
            if tenant is None:
                raise ValueError("Enterprise credential is missing from the monitored database")
            tenant_id = tenant[0]

            async def capture(name, analyze, call, *args):
                # A failing diagnostic rolls back to its savepoint, allowing the other plans to run.
                try:
                    async with connection.transaction():
                        explain = Explain(connection, analyze)
                        await call(explain, *args)
                except psycopg.Error as exc:
                    plans[name] = {"error": exc.sqlstate or type(exc).__name__}
                else:
                    plans[name] = explain.plan

            list_args = (tenant_id, start, end, None)
            await capture("date_range", True, events.list_events, *list_args, None, limit)
            # Use a real tenant row for the keyset predicate when this range has history.
            try:
                async with connection.transaction():
                    cursor = await connection.execute(
                        """SELECT occurred_at, event_id FROM public.usage_events
                           WHERE tenant_id = %s AND occurred_at >= %s AND occurred_at < %s
                           ORDER BY occurred_at DESC, event_id DESC OFFSET %s LIMIT 1""",
                        (tenant_id, start, end, stage["page_size"] - 1),
                    )
                    position = await cursor.fetchone()
                position_source = "data" if position else "synthetic for sparse or empty range"
            except psycopg.Error as exc:
                position = None
                position_source = f"synthetic after cursor probe error ({exc.sqlstate or type(exc).__name__})"
            await capture("cursor_pagination", True, events.list_events, *list_args,
                          position or (end - timedelta(milliseconds=1), uuid4()), limit)
            for days in stage["summary_days"]:
                await capture(f"usage_summary_{days}d", True, events.summarize, tenant_id,
                              end - timedelta(days=days), end, None, Granularity.DAY)
            for size in sorted({1, 10, 100, 500, *(s["batch"] for s in stage["scenarios"])}):
                payload = [
                    EventInput(event_id=uuid4(), occurred_at=end, event_type=1, quantity=1)
                    for _ in range(size)
                ]
                await capture("insert_single" if size == 1 else f"insert_batch_{size}", analyze_writes,
                              events.insert_events, tenant_id, payload)
        finally:
            await connection.rollback()

    target.write_text(json.dumps({
        "read_end": stage["read_end"], "tenant_id": tenant_id, "read_days": stage["list_days"],
        "cursor_position_source": position_source,
        "insert_analyze": analyze_writes, "insert_transaction": "rolled back", "plans": plans,
    }, default=str, indent=2) + "\n")
    return {name: summarize_plan(value) for name, value in plans.items()}


def summarize_plan(value):
    if "error" in value:
        return {"error": value["error"]}
    root = value["Plan"]
    partitions, indexes, sorts = set(), set(), set()
    actual_scan_rows = 0
    removed = 0
    nodes = [root]
    had_scan = False
    while nodes:
        node = nodes.pop()
        nodes.extend(node.get("Plans", []))
        removed += node.get("Subplans Removed", 0)
        relation = node.get("Relation Name", "")
        if relation.startswith("usage_events_"):
            partitions.add(relation)
        if "Index Name" in node:
            indexes.add(node["Index Name"])
        if "Sort" in node["Node Type"]:
            sorts.add(node.get("Sort Method", node["Node Type"]))
        if relation and node["Node Type"].endswith("Scan") and "Actual Rows" in node:
            had_scan = True
            actual_scan_rows += node["Actual Loops"] * (
                node["Actual Rows"] + node.get("Rows Removed by Filter", 0) + node.get("Rows Removed by Index Recheck", 0)
            )
    return {
        "execution_ms": value.get("Execution Time"), "planning_ms": value.get("Planning Time"),
        "partitions_in_plan": sorted(partitions), "subplans_removed_at_startup": removed,
        "indexes": sorted(indexes), "sorts": sorted(sorts),
        "scan_rows_approx": actual_scan_rows if had_scan else None,
        "shared_buffer_hits": root.get("Shared Hit Blocks"), "shared_buffer_reads": root.get("Shared Read Blocks"),
        "wal_bytes": root.get("WAL Bytes"), "temp_blocks_written": root.get("Temp Written Blocks"),
    }


def append_sample(file, sample):
    file.write(json.dumps(sample, default=str, separators=(",", ":")) + "\n")
    file.flush()
