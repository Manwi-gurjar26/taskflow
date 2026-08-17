"""Break each guarantee on purpose and check the test suite notices.

A green suite proves nothing by itself -- tests can pass while asserting nothing that
matters. Every mutation below removes a real guarantee the design depends on. If the suite
still passes with one applied, the tests covering that guarantee are decoration and the
output says so.

Runs the suite on the host, so it needs the dev dependencies and a reachable Redis:

    pip install -r requirements-dev.txt
    docker compose up -d redis
    python scripts/mutate.py

Source files are restored in a `finally`, and the baseline is re-checked at the end, so an
interrupted run cannot leave a mutation behind.
"""

import pathlib
import re
import subprocess
import sys

PROJECT_DIR = pathlib.Path(__file__).resolve().parent.parent

# (label, file, original snippet, broken replacement)
MUTATIONS = [
    ("reaper drops the ZREM claim guard", "app/worker.py",
     "        if r.zrem(INFLIGHT_KEY, job_id):\n            r.lpush(QUEUE_KEY, job_id)",
     "        r.zrem(INFLIGHT_KEY, job_id)\n        if True:\n            r.lpush(QUEUE_KEY, job_id)"),

    ("requeue drops the ZREM claim guard", "app/worker.py",
     "        if r.zrem(DELAYED_KEY, job_id):\n            r.lpush(QUEUE_KEY, job_id)",
     "        r.zrem(DELAYED_KEY, job_id)\n        if True:\n            r.lpush(QUEUE_KEY, job_id)"),

    ("off-by-one: one attempt too many before the DLQ", "app/worker.py",
     "        if attempts < max_attempts:",
     "        if attempts <= max_attempts:"),

    ("lease is never released (finally removed)", "app/worker.py",
     "    finally:\n        r.zrem(INFLIGHT_KEY, job_id)",
     "    finally:\n        pass"),

    ("terminal states no longer clear a pending retry", "app/worker.py",
     '        r.zrem(DELAYED_KEY, job_id)\n        r.hset(key, mapping={"status": "done"',
     '        r.hset(key, mapping={"status": "done"'),

    ("reaper ignores the deadline and reaps everything", "app/worker.py",
     "    expired = r.zrangebyscore(INFLIGHT_KEY, 0, time.time())",
     "    expired = r.zrangebyscore(INFLIGHT_KEY, 0, time.time() + 10_000)"),

    ("backoff loses its jitter", "app/worker.py",
     "    return min(2 ** (attempts - 1), MAX_BACKOFF_SECONDS) + random.uniform(0, JITTER_SECONDS)",
     "    return float(min(2 ** (attempts - 1), MAX_BACKOFF_SECONDS))"),

    ("backoff loses its cap", "app/worker.py",
     "    return min(2 ** (attempts - 1), MAX_BACKOFF_SECONDS) + random.uniform(0, JITTER_SECONDS)",
     "    return 2 ** (attempts - 1) + random.uniform(0, JITTER_SECONDS)"),

    ("result goes back to being an escaped string", "app/main.py",
     '        result=json.loads(data["result"]) if data.get("result") else None,',
     '        result=data.get("result") or None,'),

    ("unknown task names are accepted", "app/main.py",
     "    if job.task not in TASK_REGISTRY:",
     "    if False:"),

    ("id is queued before the record is written", "app/main.py",
     "    r.lpush(QUEUE_KEY, job_id)\n    return _load_job(job_id)",
     "    return _load_job(job_id)"),

    ("replay forgets to reset attempts", "app/main.py",
     '    r.hset(task_key(job_id), mapping={"status": "queued", "attempts": 0, "updated_at": time.time()})',
     '    r.hset(task_key(job_id), mapping={"status": "queued", "updated_at": time.time()})'),

    ("replay does not check the job was in the DLQ", "app/main.py",
     '    if not r.lrem(DLQ_KEY, 0, job_id):\n        raise HTTPException(404, "job not found in DLQ")',
     "    r.lrem(DLQ_KEY, 0, job_id)\n    if False:\n        pass"),
]


def read_source(path: pathlib.Path) -> str:
    # newline="" on both sides so patching never rewrites the file's line endings.
    # Without it, Python translates "\n" to "\r\n" on Windows and every mutated file
    # comes back CRLF, which .gitattributes then has to undo.
    with open(path, "r", encoding="utf-8", newline="") as handle:
        return handle.read()


def write_source(path: pathlib.Path, text: str) -> None:
    with open(path, "w", encoding="utf-8", newline="") as handle:
        handle.write(text)


def run_suite() -> tuple[int, list[str]]:
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "--no-header", "-p", "no:cacheprovider"],
        cwd=PROJECT_DIR, capture_output=True, text=True,
    )
    return proc.returncode, sorted(set(re.findall(r"^FAILED (\S+)", proc.stdout, re.M)))


def main() -> None:
    code, failed = run_suite()
    if code != 0:
        sys.exit(f"baseline is not green, fix that first:\n  " + "\n  ".join(failed))
    print(f"baseline: green\n{'-' * 78}")

    originals = {rel: read_source(PROJECT_DIR / rel) for _, rel, _, _ in MUTATIONS}
    survivors = []
    try:
        for label, rel, old, new in MUTATIONS:
            path, source = PROJECT_DIR / rel, originals[rel]
            if old not in source:
                survivors.append((label, "pattern no longer in the source"))
                print(f"!! STALE     {label}")
                continue

            write_source(path, source.replace(old, new, 1))
            code, failed = run_suite()
            write_source(path, source)

            if code == 0:
                survivors.append((label, "suite still passed"))
                print(f"!! SURVIVED  {label}")
            else:
                names = ", ".join(f.split("::")[-1] for f in failed[:3])
                extra = f" (+{len(failed) - 3} more)" if len(failed) > 3 else ""
                print(f"   caught x{len(failed):<3} {label}\n{' ' * 16}{names}{extra}")
    finally:
        for rel, source in originals.items():
            write_source(PROJECT_DIR / rel, source)

    print("-" * 78)
    code, failed = run_suite()
    print("restored, baseline " + ("green" if code == 0 else f"BROKEN: {failed}"))

    if survivors:
        print(f"\n{len(survivors)} of {len(MUTATIONS)} mutations went unnoticed:")
        for label, why in survivors:
            print(f"  - {label} ({why})")
        sys.exit(1)
    print(f"\nall {len(MUTATIONS)} mutations were caught")


if __name__ == "__main__":
    main()
