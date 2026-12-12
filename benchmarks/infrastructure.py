import json
import os
import platform
import shutil
import subprocess
import time


def command(*args, timeout=4):
    try:
        result = subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=True)
    except (OSError, subprocess.SubprocessError):
        return None
    return result.stdout.strip()


def disk(path):
    total, used, free = shutil.disk_usage(path)
    return {"total_bytes": total, "used_bytes": used, "available_bytes": free,
            "percent_used": 100 * used / total}


def postgres_disk(container):
    output = command("docker", "exec", container, "sh", "-c", 'df -Pk "${PGDATA:-/var/lib/postgresql/data}"')
    if output:
        fields = output.splitlines()[-1].split()
        try:
            total, used, free = (int(value) * 1024 for value in fields[1:4])
            return {"total_bytes": total, "used_bytes": used, "available_bytes": free,
                    "percent_used": float(fields[4].rstrip("%"))}
        except (ValueError, IndexError):
            pass
    return None


def sample(container, output_path):
    start = time.time()
    raw = command("docker", "stats", "--no-stream", "--format", "{{json .}}", container)
    stats = json.loads(raw) if raw else {}
    return {
        "epoch": time.time(),
        "docker_stats_started_epoch": start,
        "container": {
            "cpu_percent": float(stats["CPUPerc"].rstrip("%")) if stats.get("CPUPerc", "").endswith("%") else None,
            "memory": stats.get("MemUsage"), "memory_percent": stats.get("MemPerc"),
            "block_io_cumulative": stats.get("BlockIO"), "network_io_cumulative": stats.get("NetIO"),
            "pids": stats.get("PIDs"),
        },
        "postgres_filesystem": postgres_disk(container),
        "report_filesystem": disk(output_path),
        "docker_stats_available": bool(stats),
    }


def environment(container, k6):
    docker = command("docker", "info", "--format", "{{.NCPU}} {{.MemTotal}}")
    cpus, ram = (map(int, docker.split()) if docker else (None, None))
    inspect = command("docker", "inspect", "--format",
                      "{{.Config.Image}} {{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}", container)
    image, cpu_limit, memory_limit = inspect.split() if inspect else (None, None, None)
    colima = []
    for line in (command("colima", "list", "--json") or "").splitlines():
        try:
            profile = json.loads(line)
            colima.append({key: profile.get(key) for key in ("name", "status", "arch", "cpus", "memory", "disk")})
        except (ValueError, AttributeError):
            continue
    return {
        "load_generator": {"system": platform.system(), "release": platform.release(),
                           "architecture": platform.machine(), "logical_cpus": os.cpu_count(),
                           "k6": command(k6, "version")},
        "docker_engine": {"logical_cpus": cpus, "memory_bytes": ram},
        "postgres_container": {"image": image, "cpu_limit_nanocpus": int(cpu_limit) if cpu_limit else None,
                               "memory_limit_bytes": int(memory_limit) if memory_limit else None},
        "colima_profiles": colima,
    }
