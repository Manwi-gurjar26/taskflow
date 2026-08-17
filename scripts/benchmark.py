import functools
import json
import math
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

API = os.environ.get("TASKFLOW_API", "http://localhost:8000")
PROJECT_DIR = Path(__file__).resolve().parent.parent


def post_job(task: str, args: dict) -> tuple[dict, float]:
    body = json.dumps({"task": task, "args": args}).encode()
    req = urllib.request.Request(f"{API}/jobs", data=body, headers={"Content-Type": "application/json"})
    t0 = time.perf_counter()
    with urllib.request.urlopen(req) as resp:
        result = json.loads(resp.read())
    t1 = time.perf_counter()
    return result, (t1 - t0)


@functools.lru_cache(maxsize=1)
def redis_container() -> str:
    """Ask compose for the redis container id, so this works from any checkout directory."""
    out = subprocess.run(
        ["docker", "compose", "ps", "-q", "redis"],
        cwd=PROJECT_DIR, capture_output=True, text=True, check=True,
    )
    ids = out.stdout.split()
    if not ids:
        sys.exit("redis is not running -- start the stack with 'docker compose up -d' first")
    return ids[0]


def redis_cli(*args: str) -> str:
    # Resolved once, then plain `docker exec`: `docker compose exec` re-resolves the
    # project on every call, which is too slow for the poll loop in measure_throughput.
    out = subprocess.run(
        ["docker", "exec", redis_container(), "redis-cli", *args],
        capture_output=True, text=True, check=True,
    )
    return out.stdout.strip()


def percentile(sorted_vals: list[float], p: float) -> float:
    k = (len(sorted_vals) - 1) * p
    f, c = math.floor(k), math.ceil(k)
    if f == c:
        return sorted_vals[int(k)]
    return sorted_vals[f] * (c - k) + sorted_vals[c] * (k - f)


def measure_enqueue_latency(samples: int = 100) -> tuple[float, float]:
    latencies = []
    for i in range(samples):
        _, dt = post_job("send_email", {"to": f"lat{i}@test.com"})
        latencies.append(dt * 1000)
    latencies.sort()
    return percentile(latencies, 0.50), percentile(latencies, 0.99)


def measure_throughput(n_jobs: int, workers: int) -> float:
    subprocess.run(
        ["docker", "compose", "up", "-d", "--scale", f"worker={workers}"],
        cwd=PROJECT_DIR, capture_output=True, check=True,
    )
    time.sleep(2)
    redis_cli("FLUSHDB")

    start = time.perf_counter()
    for i in range(n_jobs):
        post_job("send_email", {"to": f"user{i}@test.com"})

    while True:
        q = int(redis_cli("LLEN", "taskflow:queue"))
        delayed = int(redis_cli("ZCARD", "taskflow:delayed"))
        inflight = int(redis_cli("ZCARD", "taskflow:inflight"))
        if q == 0 and delayed == 0 and inflight == 0:
            break
        time.sleep(0.1)
    elapsed = time.perf_counter() - start
    return n_jobs / elapsed


if __name__ == "__main__":
    n_jobs = int(sys.argv[1]) if len(sys.argv) > 1 else 500

    p50, p99 = measure_enqueue_latency()
    print(f"enqueue latency: p50={p50:.2f}ms p99={p99:.2f}ms")

    for workers in (1, 4, 8):
        throughput = measure_throughput(n_jobs, workers)
        print(f"workers={workers} jobs={n_jobs} throughput={throughput:.1f} jobs/sec")
