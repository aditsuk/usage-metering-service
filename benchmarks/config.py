import json
import os
import re
import secrets
import stat
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

from app.auth import hash_api_key
from app.config import Settings

ROOT = Path(__file__).resolve().parent
COHORTS = {"enterprise": 2, "medium": 6, "small": 20}
STAGES = [
    ("warmup", 100, 10, 30),
    ("low", 500, 25, 60),
    ("medium", 1000, 50, 60),
    ("high", 5000, 100, 60),
    ("stress", 10000, 200, 15),
]


def setting(name, default):
    return os.environ.get(name) or default


def integer(name, default, minimum=1, maximum=None):
    value = int(setting(name, default))
    if value < minimum or (maximum is not None and value > maximum):
        raise ValueError(f"{name} is out of range")
    return value


def seconds(name, default):
    match = re.fullmatch(r"([1-9][0-9]*)([smh]?)", str(setting(name, default)))
    if not match:
        raise ValueError(f"{name} must be a positive duration, e.g. 30s or 2m")
    return int(match[1]) * {"": 1, "s": 1, "m": 60, "h": 3600}[match[2]]


def enabled(name):
    return setting(name, "0") == "1"


def json_file(path, data):
    path.write_text(json.dumps(data, default=str, indent=2) + "\n")


def events_per_iteration(spec):
    return {"read": 0, "duplicate": 2, "write": spec["batch"]}[spec["kind"]]


def tenants_path():
    return Path(setting("TENANTS_FILE", ROOT / "tenants.local.json")).expanduser().resolve()


def read_keys(path):
    if not stat.S_ISREG(path.stat().st_mode) or path.stat().st_mode & 0o077:
        raise ValueError("TENANTS_FILE must be a regular file with owner-only permissions (chmod 600)")
    keys = json.loads(path.read_text())
    if not isinstance(keys, dict) or set(keys) != set(COHORTS):
        raise ValueError("TENANTS_FILE must contain enterprise, medium and small arrays")
    all_keys = []
    for cohort, values in keys.items():
        if not isinstance(values, list) or not values or any(
            not isinstance(key, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{43,128}", key) for key in values
        ):
            raise ValueError(f"Invalid API key list for {cohort}")
        all_keys.extend(values)
    if len(all_keys) != len(set(all_keys)):
        raise ValueError("Each benchmark tenant requires a distinct API key")
    return keys


def provision(dsn, path):
    import psycopg

    keys = {name: [secrets.token_urlsafe(32) for _ in range(size)] for name, size in COHORTS.items()}
    # Exclusive creation protects any existing credentials. Keep the keys if the server
    # disconnects at commit so an operator can still identify any tenants it created.
    with psycopg.connect(dsn, connect_timeout=5) as connection:
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as file:
            json.dump(keys, file, indent=2)
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
        with connection.cursor() as cursor:
            cursor.executemany(
                "INSERT INTO public.tenants (name, api_key_hash) VALUES (%s, %s)",
                [
                    (f"benchmark-{cohort}-{hash_api_key(key).hex()[:12]}", hash_api_key(key))
                    for cohort, values in keys.items() for key in values
                ],
            )


def config(mode, settings: Settings):
    mixed_listing = mode == "event-listing"
    base_url = setting("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
    url = urlsplit(base_url)
    if (url.scheme not in {"http", "https"} or not url.hostname or url.username is not None
            or url.path or url.query or url.fragment):
        raise ValueError("BASE_URL must be an HTTP(S) origin without credentials, a path or query")
    max_days = integer("READ_MAX_DAYS", settings.max_range_days, maximum=366)
    summary_days = [] if mixed_listing else [days for days in (1, 7, 30, 90) if days <= max_days]
    case = "list" if mixed_listing else setting("READ_SCENARIO", "mix")
    if case not in {"mix", "list", *(f"summary-{days}" for days in summary_days)}:
        raise ValueError("READ_SCENARIO must be mix, list or a supported summary-<days> range")
    batch = integer("BATCH_SIZE", 10, maximum=500)
    vus = integer("CONCURRENCY", 32)
    workloads = {"read", "write", "mixed", "duplicate", "noisy"}
    workload = "mixed" if mixed_listing else setting("WORKLOAD", "mixed")
    if workload not in workloads:
        raise ValueError("WORKLOAD must be read, write, mixed, duplicate or noisy")
    if mode in workloads:
        workload = mode
    if mode == "progression" or mixed_listing:
        stages = STAGES if enabled("INCLUDE_STRESS") else STAGES[:-1]
    elif mode == "stress":
        stages = STAGES[-1:]
    elif mode == "smoke":
        stages = [("smoke", 0, 0, 5)]
    else:
        stages = [(workload, 100, 10, 30)]
    stages = [(name, write, read, seconds(f"{name.upper()}_DURATION", seconds("DURATION", duration)))
              for name, write, read, duration in stages]
    default_end = datetime.now(UTC) + timedelta(seconds=sum(stage[3] for stage in stages), minutes=5)
    read_end = datetime.fromisoformat(setting("READ_END", default_end.isoformat()))
    if read_end.tzinfo is None:
        raise ValueError("READ_END requires a timezone")

    def write_scenario(name, eps, batch, cohort="weighted", duplicate=False):
        return dict(name=name, kind="duplicate" if duplicate else "write",
                    rate=eps, unit=2 if duplicate else batch, case="", batch=batch,
                    cohort=cohort, vus=vus)

    def read_scenario(name, rps, case, cohort="weighted"):
        return dict(name=name, kind="read", rate=rps, unit=1, case=case, batch=1, cohort=cohort, vus=vus)

    result = []
    for name, write, read, duration in stages:
        if mode == "smoke":
            scenarios = [write_scenario(f"write_{size}", size, size) for size in (1, 10, 100, 500)]
            scenarios += [
                write_scenario("duplicate", 2, 1, duplicate=True),
                write_scenario("noisy_write", 10, 10, "heavy"),
                read_scenario("noisy_read", 1, "list", "small"),
                *(read_scenario(f"summary_{days}", 1, f"summary-{days}") for days in summary_days),
            ]
            for scenario in scenarios:
                scenario["vus"] = 1
                scenario["unit"] = scenario["rate"] * (duration + 1)
        else:
            write = integer("WRITE_RPS", write)
            read = integer("READ_RPS", read)
            scenarios = []
            if workload in {"write", "mixed"}:
                scenarios.append(write_scenario("write", write, batch))
            if workload in {"read", "mixed"}:
                scenarios.append(read_scenario("event_listing" if mixed_listing else "read", read, case))
            if workload == "duplicate":
                scenarios.append(write_scenario("duplicate", write, 1, duplicate=True))
            if workload == "noisy":
                scenarios.extend([write_scenario("noisy_write", write, batch, "heavy"),
                                  read_scenario("noisy_read", read, case, "small")])
        result.append({
            "name": name, "duration": duration, "scenarios": scenarios, "smoke": mode == "smoke",
            "base_url": base_url, "read_end": read_end.astimezone(UTC).isoformat(timespec="milliseconds"),
            "summary_days": summary_days, "list_days": integer("LIST_DAYS", min(7, max_days), maximum=max_days),
            "page_size": integer("PAGE_SIZE", min(100, settings.max_page_size), maximum=1000),
            "request_timeout": integer("REQUEST_TIMEOUT", 10, maximum=120),
            "write_history_days": integer("WRITE_HISTORY_DAYS", 0, minimum=0, maximum=366),
        })
    return result
