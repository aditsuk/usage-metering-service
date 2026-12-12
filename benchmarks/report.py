import csv
import gzip
import json
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from math import ceil
from urllib.parse import parse_qsl

from benchmarks.config import events_per_iteration, json_file
from benchmarks.postgres import summarize_plan

TIMINGS = {"http_req_duration", "app", "pool_acquire", "pool_busy", "db_roundtrip"}
EVENTS = {"events_inserted", "events_duplicate", "events_attempted", "invalid_responses", "duplicate_pair_mismatch"}


@dataclass
class Trend:
    bins: Counter = field(default_factory=Counter)
    count: int = 0
    total: float = 0.0
    minimum: float = float("inf")
    maximum: float = 0.0

    def add(self, value):
        self.bins[round(value * 10)] += 1
        self.count += 1
        self.total += value
        self.minimum = min(self.minimum, value)
        self.maximum = max(self.maximum, value)

    def summary(self):
        ranks = {f"p{p}": ceil(self.count * p / 100) for p in (50, 95, 99)}
        result = {"samples": self.count, "min": self.minimum, "avg": self.total / self.count, "max": self.maximum}
        seen = 0
        for value, count in sorted(self.bins.items()):
            seen += count
            for name, rank in ranks.items():
                if seen >= rank:
                    result.setdefault(name, value / 10)
            if "p99" in result:
                break
        return result


@dataclass
class Metrics:
    trends: dict = field(default_factory=lambda: defaultdict(Trend))
    status: Counter = field(default_factory=Counter)
    events: Counter = field(default_factory=Counter)

    def add(self, metric, value, status):
        if metric in TIMINGS:
            self.trends[metric].add(value * 100 if metric == "pool_busy" else value)
        elif metric == "http_reqs":
            self.status[status or "0"] += int(value)
        else:
            self.events[metric] += int(value)

    def summary(self, seconds):
        total = self.status.total()
        failed = total - self.status["200"]
        return {
            "requests": total, "requests_per_second": total / seconds,
            "successful_requests_per_second": self.status["200"] / seconds,
            "status_codes": dict(self.status), "http_error_rate": failed / total if total else None,
            "attempted_events": self.events["events_attempted"],
            "inserted_events": self.events["events_inserted"],
            "inserted_events_per_second": self.events["events_inserted"] / seconds,
            "duplicate_events": self.events["events_duplicate"],
            "duplicate_events_per_second": self.events["events_duplicate"] / seconds,
            "invalid_responses": self.events["invalid_responses"],
            "duplicate_pair_mismatch": self.events["duplicate_pair_mismatch"],
            "latency_ms": {key: value.summary() for key, value in self.trends.items() if key != "pool_busy"},
            "pool_utilization_percent": self.trends["pool_busy"].summary() if "pool_busy" in self.trends else None,
        }


def collect_api(path, seconds):
    groups = defaultdict(Metrics)
    dropped = Counter()
    if not path.exists():
        return {}, dropped, False
    try:
        with gzip.open(path, "rt", newline="") as file:
            for row in csv.DictReader(file):
                metric = row["metric_name"]
                if metric == "dropped_iterations":
                    dropped[row["scenario"]] += int(float(row["metric_value"]))
                if metric not in TIMINGS | EVENTS | {"http_reqs"} or not row["name"]:
                    continue
                endpoint = row["name"]
                tags = dict(parse_qsl(row["extra_tags"]))
                value = float(row["metric_value"])
                for group in (
                    "all", "writes" if endpoint.startswith("POST ") else "reads",
                    endpoint, f'{endpoint} | {tags.get("variant", "?")} | {tags.get("cohort", "?")} | {row["scenario"]}',
                ):
                    groups[group].add(metric, value, row["status"])
    except (EOFError, gzip.BadGzipFile):
        return {key: group.summary(seconds) for key, group in groups.items()}, dropped, False
    return {key: group.summary(seconds) for key, group in groups.items()}, dropped, True


def read_jsonl(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def stage_database(samples, start, end, inserted):
    wal, covered, lock_waiters, temp_bytes, wal_full, wal_sync, wal_sync_ms = 0, 0, 0, 0, 0, 0, 0
    ops = defaultdict(lambda: [0, 0])
    for sample in samples:
        if "database" not in sample or not sample["interval_seconds"]:
            continue
        elapsed = sample["interval_seconds"]
        right = sample["epoch"]
        overlap = max(0, min(end, right) - max(start, right - elapsed))
        if not overlap:
            continue
        weight = overlap / elapsed
        db = sample["database"]
        lock_waiters = max(lock_waiters, db["ungranted_locks"])
        temp_bytes += weight * db["delta"].get("temp_bytes", 0)
        wal_delta = sample["cluster"]["wal"]["delta"]
        wal_bytes = wal_delta.get("insert_position_bytes", wal_delta.get("wal_bytes"))
        if wal_bytes is not None:
            covered += overlap
            wal += weight * wal_bytes
        wal_full += weight * wal_delta.get("wal_buffers_full", 0)
        wal_sync += weight * wal_delta.get("wal_sync", 0)
        wal_sync_ms += weight * wal_delta.get("wal_sync_time", 0)
        for op in db["application_query_stats"]:
            totals = ops[op["operation"]]
            totals[0] += weight * op["calls"]
            totals[1] += weight * op["total_exec_time"]
    return {
        "wal_mib_per_second": wal / covered / 1024**2 if covered else None,
        "wal_bytes_per_inserted_event_estimate": wal / inserted if covered and inserted else None,
        "wal_seconds_covered": covered, "wal_buffers_full_estimate": wal_full,
        "mean_wal_sync_ms": wal_sync_ms / wal_sync if wal_sync and wal_sync_ms else None,
        "max_observed_lock_waiters": lock_waiters, "temp_bytes_estimate": temp_bytes,
        "mean_sql_execution_ms": {key: ms / calls for key, (calls, ms) in ops.items() if calls},
    }


def run_wal(samples, inserted):
    if len(samples) < 2:
        return {}
    wal = [sample["cluster"]["wal"] for sample in samples]
    field = "insert_position_bytes" if wal[0].get("insert_position_bytes") is not None else "wal_bytes"
    if any(field not in row["delta"] for row in wal[1:]):
        return {}
    elapsed = samples[-1]["epoch"] - samples[0]["epoch"]
    generated = int(wal[-1][field]) - int(wal[0][field])
    return {
        "sample_window_seconds": elapsed, "cluster_wal_bytes": generated,
        "source": field,
        "cluster_wal_mib_per_second": generated / elapsed / 1024**2 if elapsed > 0 else None,
        "cluster_wal_bytes_per_acknowledged_insert": generated / inserted if inserted else None,
    }


def show(value, digits=2):
    return "—" if value is None else f"{value:.{digits}f}"


def metric(api, group, name="http_req_duration", percentile="p95"):
    return api.get(group, {}).get("latency_ms", {}).get(name, {}).get(percentile)


def make_report(directory):
    manifest = json.loads((directory / "benchmark.json").read_text())
    database = read_jsonl(directory / "postgres.jsonl")
    infra = read_jsonl(directory / "infrastructure.jsonl")
    limits = manifest["limits"]
    stages = []
    rows = []
    findings = []
    stop = None
    previous = {}
    total_inserted = 0
    for run in manifest["runs"]:
        stage = run["stage"]
        seconds = stage["duration"]
        api, dropped, complete = collect_api(directory / stage["name"] / "api.csv.gz", seconds)
        name = stage["name"]
        write_offer = read_offer = 0
        missed_events = sum(
            dropped.get(s["name"], 0) * events_per_iteration(s) for s in stage["scenarios"]
        )
        missed_reads = sum(dropped.get(s["name"], 0) for s in stage["scenarios"] if s["kind"] == "read")
        offered_by_endpoint = defaultdict(lambda: {"events_per_second": 0, "requests_per_second": 0,
                                                  "dropped_iterations": 0})
        for spec in stage["scenarios"]:
            iterations_per_second = 1 / seconds if stage["smoke"] else spec["rate"] / spec["unit"]
            if spec["kind"] == "read":
                if spec["case"] == "mix":
                    # A random mix has one scheduled arrival stream. Endpoint split is observed.
                    endpoint = "GET mixed read stream"
                else:
                    endpoint = "GET /v1/events" if spec["case"] == "list" else "GET /v1/usage/summary"
                rate = iterations_per_second
                read_offer += rate
            else:
                endpoint = "POST /v1/events" if spec["batch"] == 1 else "POST /v1/events/batch"
                rate = iterations_per_second * (2 if spec["kind"] == "duplicate" else 1)
                event_rate = iterations_per_second * events_per_iteration(spec)
                write_offer += event_rate
                offered_by_endpoint[endpoint]["events_per_second"] += event_rate
            offered_by_endpoint[endpoint]["requests_per_second"] += rate
            offered_by_endpoint[endpoint]["dropped_iterations"] += dropped.get(spec["name"], 0)

        all_requests = api.get("all", {})
        reads = api.get("reads", {})
        inserted = all_requests.get("inserted_events")
        total_inserted += inserted or 0
        committed = all_requests.get("inserted_events_per_second")
        successful_reads = reads.get("successful_requests_per_second", 0 if all_requests else None)
        write_p95, read_p95, p99 = metric(api, "writes"), metric(api, "reads"), metric(api, "all", percentile="p99")
        error = all_requests.get("http_error_rate")
        start, end = run["started_epoch"], run["finished_epoch"]
        db = stage_database(database, start, end, inserted)
        cpu = [p["container"]["cpu_percent"] for p in infra if p["container"]["cpu_percent"] is not None
               and p["docker_stats_started_epoch"] <= end and p["epoch"] >= start]
        mean_cpu = sum(cpu) / len(cpu) if cpu else None
        stages.append({
            "workload": name, "k6_exit_code": run["k6_exit_code"], "api_csv_complete": complete,
            "offered_events_per_second": write_offer, "offered_read_requests_per_second": read_offer,
            "scheduled_events_per_second": (all_requests["attempted_events"] + missed_events) / seconds if api else None,
            "observed_read_arrivals_per_second": (reads.get("requests", 0) + missed_reads) / seconds if api else None,
            "dropped_iterations_by_scenario": dict(dropped), "events_unsent_from_drops": missed_events,
            "reads_unsent_from_drops": missed_reads, "offered_by_endpoint": dict(offered_by_endpoint),
            "postgres": db, "container_cpu_percent": mean_cpu, "by_endpoint_variant_and_cohort": api,
        })
        rows.append(f"| {name} | {show(write_offer)} / {show(committed)} | {show(read_offer)} / "
                    f"{show(successful_reads)} | {show(write_p95)} | {show(read_p95)} | {show(p99)} | "
                    f"{show(error * 100 if error is not None else None)} | {show(mean_cpu)} | "
                    f'{show(db["wal_mib_per_second"])} |')
        if not complete or run["k6_exit_code"]:
            findings.append(f"- **{name}** produced incomplete results or a failed k6 exit ({run['k6_exit_code']}).")
        violations = []
        for value, limit, label in ((write_p95, limits["write_p95_ms"], "write p95"),
                                    (read_p95, limits["read_p95_ms"], "read p95"),
                                    (error * 100 if error is not None else None, limits["error_percent"], "HTTP error percent")):
            if value is not None and value > limit:
                violations.append(f"{label} {show(value)} exceeded {limit}")
        for label, offered, observed in (("writes", write_offer, committed), ("reads", read_offer, successful_reads)):
            old = previous.get(label)
            if old and observed is not None and offered >= 1.1 * old[0] and observed <= 1.05 * old[1]:
                violations.append(f"successful {label} increased at most 5% as the offered rate increased")
            if offered and observed is not None:
                previous[label] = (offered, observed)
        if violations:
            stop = stop or name
            findings.append(f"- **{name}** " + ", ".join(violations) + ".")
        if dropped.total():
            findings.append(f"- **{name}** dropped {dropped.total():,} arrivals. Inspect load-generator resource "
                            "headroom and whether in-flight requests exhausted the configured VUs.")
        pool = metric(api, "all", "pool_acquire")
        roundtrip = metric(api, "all", "db_roundtrip")
        if not stage["smoke"] and pool is not None and roundtrip is not None and pool >= max(2, roundtrip / 2):
            findings.append(f"- **{name}** pool acquisition p95 was {show(pool)} ms with database round-trip p95 "
                            f"at {show(roundtrip)} ms. Pool queueing may contribute to the response time.")
        if not stage["smoke"]:
            for endpoint in (key for key in api if key.startswith(("GET ", "POST ")) and " | " not in key):
                app_ms = metric(api, endpoint, "app", "avg")
                db_ms = metric(api, endpoint, "db_roundtrip", "avg")
                if app_ms and db_ms and db_ms >= max(5, app_ms / 2):
                    findings.append(f"- **{name}** {endpoint} averaged {show(db_ms)} ms in database round trips "
                                    f"and {show(app_ms)} ms in the application. Compare the statement execution "
                                    "and wait samples to locate the time within those round trips.")
        if db["max_observed_lock_waiters"]:
            findings.append(f'- **{name}** sampled up to {db["max_observed_lock_waiters"]} ungranted locks. '
                            "Inspect the database wait events alongside the endpoint timings.")
        if db["temp_bytes_estimate"]:
            findings.append(f'- **{name}** PostgreSQL recorded roughly {db["temp_bytes_estimate"]:,.0f} bytes of '
                            "temporary files in overlapping samples. Inspect statement and plan spill counters.")
        cpus = manifest.get("environment", {}).get("docker_engine", {}).get("logical_cpus")
        cpu_limit = manifest.get("environment", {}).get("postgres_container", {}).get("cpu_limit_nanocpus")
        capacity = min(cpus, cpu_limit / 1e9) if cpus and cpu_limit else cpus
        if capacity and mean_cpu is not None and mean_cpu >= 85 * capacity:
            findings.append(f"- **{name}** PostgreSQL container CPU averaged {show(mean_cpu)}% of "
                            f"{capacity:g} logical cores of capacity, indicating CPU pressure.")
        if db["wal_buffers_full_estimate"] >= 1:
            findings.append(f'- **{name}** sampled about {db["wal_buffers_full_estimate"]:,.0f} WAL-buffer-full '
                            "increments. Check WAL I/O timing and checkpoint activity.")
    plans_file = directory / "plans.json"
    plans = json.loads(plans_file.read_text()) if plans_file.exists() else {}
    plan_analysis = {key: summarize_plan(value) for key, value in plans.get("plans", {}).items()}
    wal = run_wal(database, total_inserted)
    json_file(directory / "api-summary.json", {"stages": stages, "first_limit_or_plateau": stop,
                                                "plan_analysis": plan_analysis, "run_wal": wal})

    initial = manifest.get("dataset_before", {})
    final = manifest.get("dataset_after", {})
    wal_paragraph = [
        "", f'Across the full monitoring window, the cluster generated {wal["cluster_wal_bytes"]:,} WAL bytes and '
        f'{show(wal["cluster_wal_bytes_per_acknowledged_insert"])} WAL bytes per acknowledged insert.',
    ] if wal else []
    summary = [
        "# Benchmark summary", "", f'Run status **{manifest["status"]}**. Profile **{manifest["mode"]}**.', "",
        f'Estimated live rows changed from {initial["estimated_live_rows"]:,} to {final["estimated_live_rows"]:,}.'
        if initial and final else "Dataset estimates are available in benchmark.json when collected.",
        "", "| Workload | Events/sec offered / committed | Read RPS offered / successful | Write p95 ms | "
        "Read p95 ms | p99 ms | Error rate % | CPU % | WAL MiB/s |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|", *rows,
        "", "Rates use the configured stage duration. Latency percentiles use 0.1 ms bins. "
        "Docker CPU uses 100% per logical core. WAL estimates prorate overlapping cluster samples.",
        *wal_paragraph,
        "", "## Throughput limits and bottlenecks", "",
        f"First observed threshold breach or throughput plateau **{stop}**." if stop else
        "No threshold breach or throughput plateau was observed in the recorded stage data." if stages else
        "No workload measurements were recorded.",
        "", *(findings or ["The recorded metrics did not isolate a bottleneck."]),
        "", "## SQL execution plans", "",
    ]
    if plan_analysis:
        summary.extend([
            "| Query | Execution ms | Partitions | Indexes | Sort method | Rows scanned (approx.) | Shared hits | Shared reads |",
            "|---|---:|---|---|---|---:|---:|---:|",
        ])
        for name, p in plan_analysis.items():
            if "error" in p:
                summary.append(f'| {name} | {p["error"]} | — | — | — | — | — | — |')
                continue
            summary.append(f'| {name} | {show(p["execution_ms"])} | {", ".join(p["partitions_in_plan"]) or "—"} | '
                           f'{", ".join(p["indexes"]) or "—"} | {", ".join(p["sorts"]) or "—"} | '
                           f'{show(p["scan_rows_approx"], 0)} | {show(p["shared_buffer_hits"], 0)} | '
                           f'{show(p["shared_buffer_reads"], 0)} |')
    else:
        summary.append("No SQL plans were captured for this run.")
    summary.extend(["", "See api-summary.json for HTTP status counts, per-endpoint and cohort metrics, duplicates, "
                    "dropped arrivals, application timing and WAL bytes per acknowledged insert.", ""])
    (directory / "summary.md").write_text("\n".join(summary))
    return stages
