import argparse
import asyncio
import json
import os
import shutil
import signal
import subprocess
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import uuid4

import psycopg
from pydantic import ValidationError

from app.config import Settings
from benchmarks import infrastructure, postgres
from benchmarks.config import (
    ROOT, config, enabled, events_per_iteration, integer, json_file, provision, read_keys, seconds, setting, tenants_path,
)
from benchmarks.report import make_report

RESULTS = ROOT / "results"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def preflight(stage, keys):
    end = datetime.fromisoformat(stage["read_end"])
    query = urlencode({"from": (end - timedelta(days=stage["list_days"])).isoformat(),
                       "to": stage["read_end"], "limit": 1})
    opener = build_opener(NoRedirect)
    counts = {}
    for cohort, values in keys.items():
        populated = 0
        for key in values:
            request = Request(stage["base_url"] + "/v1/events?" + query, headers={"X-API-Key": key})
            try:
                with opener.open(request, timeout=stage["request_timeout"]) as response:
                    populated += bool(json.load(response)["events"])
            except HTTPError as exc:
                raise ValueError(f"Authenticated preflight failed for {cohort} (HTTP {exc.code})") from None
            except (URLError, TimeoutError, KeyError, ValueError):
                raise ValueError(f"Authenticated preflight could not read the events API for {cohort}") from None
        counts[cohort] = {"authenticated": len(values), "nonempty_listing_window": populated}
    return counts


def new_directory():
    root = Path(setting("RESULTS_DIR", RESULTS)).resolve()
    name = datetime.now(UTC).strftime("%Y%m%dT%H%M%S") + "Z-" + uuid4().hex[:6]
    path = root / name
    path.mkdir(parents=True, mode=0o700)
    return path


def sampler(dsn, container, interval, directory, stop, ready, errors):
    try:
        with (postgres.connect(dsn) as connection,
              (directory / "postgres.jsonl").open("w") as pg,
              (directory / "infrastructure.jsonl").open("w") as infra):
            monitor = postgres.Monitor(connection)

            def sample():
                postgres.append_sample(pg, monitor.sample())
                postgres.append_sample(infra, infrastructure.sample(container, directory))

            while not stop.is_set():
                started = time.monotonic()
                sample()
                ready.set()
                stop.wait(max(0, interval - (time.monotonic() - started)))
            if ready.is_set():
                sample()
    except (OSError, ValueError, psycopg.Error) as exc:
        errors.append(safe_error(exc))
    finally:
        ready.set()


def growth_estimate(stages, dataset, pg_disk, reports_disk):
    count = requests = 0
    for stage in stages:
        for spec in stage["scenarios"]:
            # The scheduler can start an iteration at both time zero and the end boundary.
            iterations = stage["duration"] * spec["rate"] // spec["unit"] + 1
            unique = 1 if spec["kind"] == "duplicate" else events_per_iteration(spec)
            count += iterations * unique
            requests += iterations * (2 if spec["kind"] == "duplicate" else 1)
    # Include heap, TOAST and indexes. Sparse/small tables cannot provide a stable ratio.
    observed = dataset["total_bytes"] / max(dataset["estimated_live_rows"], 1)
    bytes_per_event = max(1024, round(observed * 1.5) if dataset["estimated_live_rows"] >= 1000 else 1024)
    relation_bytes = count * bytes_per_event
    wal_allowance = 3 * relation_bytes
    report_bytes = requests * 2048
    db_free = pg_disk["available_bytes"] if pg_disk else integer("PG_DISK_AVAILABLE_BYTES", 0, minimum=0)
    host_free = reports_disk["available_bytes"]
    required_db = relation_bytes + wal_allowance
    reserve = 1024**3
    return {
        "maximum_new_unique_events": count, "bytes_per_event_assumption": bytes_per_event,
        "relation_growth_bytes": relation_bytes, "wal_growth_allowance_bytes": wal_allowance,
        "report_growth_allowance_bytes": report_bytes, "postgres_available_bytes": db_free or None,
        "report_filesystem_available_bytes": host_free, "reserve_bytes": reserve,
        "passes_headroom_check": bool(db_free >= required_db + reserve and
                                      host_free >= required_db + report_bytes + reserve),
    }


def run_stage(directory, stage, keys, executable):
    folder = directory / stage["name"]
    folder.mkdir()
    stage_file = folder / "stage.json"
    json_file(stage_file, stage)
    output = folder / "api.csv.gz"
    # Pin CSV behavior and prevent inherited k6 options from altering or tracing requests.
    env = {key: os.environ[key] for key in ("PATH", "TMPDIR", "SYSTEMROOT") if key in os.environ}
    env.update(BENCHMARK_STAGE=str(stage_file), TENANTS_FILE=str(keys),
               K6_CSV_TIME_FORMAT="unix_milli", K6_NO_USAGE_REPORT="true")
    with (folder / "k6.log").open("w") as log:
        process = subprocess.Popen([executable, "run", "--quiet", "--no-color", "--out", f"csv={output}",
                                    str(ROOT / "load.js")], stdout=log, stderr=subprocess.STDOUT,
                                   env=env, start_new_session=True)
        try:
            return process.wait()
        finally:
            if process.poll() is None:
                process.send_signal(signal.SIGINT)
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def safe_error(exc):
    if isinstance(exc, psycopg.Error):
        return f"PostgreSQL operation failed ({exc.sqlstate or type(exc).__name__})"
    if isinstance(exc, ValidationError):
        return "Application settings are invalid"
    if isinstance(exc, OSError):
        return f"System operation failed ({type(exc).__name__})"
    return str(exc)


def benchmark(mode, settings, dsn, container):
    directory = new_directory()
    stages = config(mode, settings)
    interval = seconds("MONITOR_INTERVAL", 5)
    executable = shutil.which(setting("K6", "k6"))
    manifest = {
        "mode": mode, "status": "initializing", "requested_stages": stages, "runs": [], "monitor_interval_seconds": interval,
        "limits": {"write_p95_ms": integer("WRITE_P95_LIMIT_MS", 100), "read_p95_ms": integer("READ_P95_LIMIT_MS", 250),
                   "error_percent": float(setting("ERROR_LIMIT_PERCENT", 1))},
        "runner_app_settings": settings.model_dump(exclude={"database_url"}),
    }
    print(f"Benchmark artifacts: {directory}", flush=True)
    state_file = directory / "benchmark.json"
    exit_code = 0
    stop = threading.Event()
    ready = threading.Event()
    errors = []
    worker = None
    try:
        if not 0 <= manifest["limits"]["error_percent"] <= 100:
            raise ValueError("ERROR_LIMIT_PERCENT must be between 0 and 100")
        estimate_only = enabled("ESTIMATE_ONLY")
        stress = any(stage["name"] == "stress" or any(
            spec["rate"] * events_per_iteration(spec) / spec["unit"] >= 10_000 for spec in stage["scenarios"]
        ) for stage in stages)
        if not executable and not estimate_only:
            raise ValueError("Install k6 or set K6 to its executable path")
        manifest["environment"] = infrastructure.environment(container, executable or "k6")
        pg_disk = infrastructure.postgres_disk(container)
        manifest["postgres_filesystem_before"] = pg_disk
        with postgres.connect(dsn) as connection:
            json_file(directory / "postgres-config.json", postgres.rows(connection, postgres.SETTINGS, (postgres.SETTING_NAMES,)))
            manifest["dataset_before"] = postgres.dataset(connection)
        if stress or estimate_only:
            estimate = growth_estimate(stages, manifest["dataset_before"], pg_disk, infrastructure.disk(directory))
            manifest["growth_estimate"] = estimate
            json_file(directory / "growth-estimate.json", estimate)
            print(f"Estimated new events: {estimate['maximum_new_unique_events']:,}; "
                  f"relation growth: {estimate['relation_growth_bytes']:,} bytes; "
                  f"WAL allowance: {estimate['wal_growth_allowance_bytes']:,} bytes", flush=True)
            if estimate_only:
                manifest["status"] = "estimate only"
                return 0
            if not estimate["passes_headroom_check"]:
                raise ValueError("Stress disk headroom check failed. Review growth-estimate.json and PG_DISK_AVAILABLE_BYTES")
        path = tenants_path()
        keys = read_keys(path)
        manifest["authenticated_preflight"] = preflight(stages[0], keys)
        manifest["status"] = "running"
        json_file(state_file, manifest)
        worker = threading.Thread(target=sampler, args=(dsn, container, interval, directory, stop, ready, errors))
        worker.start()
        ready.wait()
        if errors:
            raise ValueError(f"Monitoring could not start. {errors[0]}")
        for stage in stages:
            if errors:
                raise ValueError(f"Monitoring stopped during the benchmark. {errors[0]}")
            print(f"Running {stage['name']} for {stage['duration']}s", flush=True)
            run = {"stage": stage, "started_epoch": time.time(), "k6_exit_code": None}
            manifest["runs"].append(run)
            try:
                run["k6_exit_code"] = run_stage(directory, stage, path, executable)
                exit_code = run["k6_exit_code"]
            finally:
                run["finished_epoch"] = time.time()
                json_file(state_file, manifest)
            if exit_code:
                break
        # PostgreSQL backends flush accumulated statistics asynchronously.
        time.sleep(1.1)
        stop.set()
        worker.join()
        if errors:
            raise ValueError(f"Monitoring failed. {errors[0]}")
        with postgres.connect(dsn) as connection:
            manifest["dataset_after"] = postgres.dataset(connection)
        manifest["status"] = "passed" if not exit_code else "k6 failed"
        if not enabled("SKIP_EXPLAIN"):
            asyncio.run(postgres.capture_plans(
                dsn, keys["enterprise"][0], stages[0], directory / "plans.json",
                enabled("EXPLAIN_WRITES"),
            ))
    except KeyboardInterrupt:
        manifest["status"] = "interrupted"
        exit_code = 130
    except (ValueError, OSError, psycopg.Error) as exc:
        manifest["status"] = "failed"
        manifest["error"] = safe_error(exc)
        print(manifest["error"], flush=True)
        exit_code = 1
    finally:
        stop.set()
        if worker and worker.ident is not None:
            worker.join()
        if errors:
            manifest["monitor_errors"] = errors
        json_file(state_file, manifest)
        make_report(directory)
    return exit_code


def main():
    parser = argparse.ArgumentParser(description="Run authenticated API benchmarks and PostgreSQL 15 diagnostics")
    parser.add_argument("mode", choices=["smoke", "write", "read", "event-listing", "mixed", "noisy", "duplicate",
                                         "stress", "progression", "metrics", "monitor", "explain", "report",
                                         "prepare-tenants"])
    parser.add_argument("run_directory", nargs="?", type=Path)
    args = parser.parse_args()
    try:
        if args.mode == "report":
            root = Path(setting("RESULTS_DIR", RESULTS))
            directory = args.run_directory or next(iter(sorted(
                (p for p in root.iterdir() if (p / "benchmark.json").is_file()), reverse=True
            )), None)
            if directory is None:
                raise ValueError("No benchmark run directory found")
            make_report(directory)
            print(directory / "summary.md")
            return 0
        settings = Settings()
        dsn = settings.database_url.get_secret_value()
        container = setting("POSTGRES_CONTAINER", "usage-metering-db")
        if not container or container.startswith("-"):
            raise ValueError("POSTGRES_CONTAINER must be a container name or ID")
        if args.mode == "prepare-tenants":
            path = tenants_path()
            provision(dsn, path)
            print(f"Created benchmark tenants and saved credentials to {path}")
        elif args.mode == "explain":
            directory = new_directory()
            stage = config("mixed", settings)[0]
            keys = read_keys(tenants_path())
            output = directory / "plans.json"
            plans = asyncio.run(postgres.capture_plans(dsn, keys["enterprise"][0], stage, output, enabled("EXPLAIN_WRITES")))
            json_file(directory / "plan-summary.json", plans)
            print(output)
            return int(any("error" in plan for plan in plans.values()))
        elif args.mode in {"metrics", "monitor"}:
            interval = seconds("MONITOR_INTERVAL", 5)
            with postgres.connect(dsn) as connection:
                monitor = postgres.Monitor(connection)
                while True:
                    started = time.monotonic()
                    print(json.dumps({"postgres": monitor.sample(), "infrastructure": infrastructure.sample(container, ROOT)},
                                     default=str), flush=True)
                    if args.mode == "metrics":
                        break
                    time.sleep(max(0, interval - (time.monotonic() - started)))
        else:
            return benchmark(args.mode, settings, dsn, container)
    except KeyboardInterrupt:
        return 130
    except (ValueError, OSError, psycopg.Error) as exc:
        print(safe_error(exc), flush=True)
        return 1
    return 0


def terminate(_signum, _frame):
    raise KeyboardInterrupt


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    raise SystemExit(main())
