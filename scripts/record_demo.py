"""Drive the running stack and record a real session transcript.

Every `cmd` entry in the transcript is a command that was actually executed against
the live stack, and every `out` entry is verbatim stdout from that command or from
the workers' own logs. Nothing is hand-written except the `comment` lines. Timings
are real wall-clock gaps; the renderer caps long idle gaps the way `asciinema -i`
does, so a 90-second benchmark doesn't become 90 seconds of static GIF.

Commands run as argv without a shell. The transcript records the equivalent POSIX
shell form so the lines are copy-pasteable; the bytes sent to the process are the
same either way.

Usage:
    docker compose up -d --build --scale worker=3
    python scripts/record_demo.py            # full session, ~4 minutes
    python scripts/record_demo.py --quick    # skip the benchmark section
"""

import json
import re
import shlex
import subprocess
import sys
import time
import urllib.request
from datetime import datetime
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
OUT_PATH = PROJECT_DIR / "docs" / "demo-session.json"
API = "http://localhost:8000"

LOG_RE = re.compile(r"^(\d{4}-\d{2}-\d{2}T[\d:.]+Z)\s(.*)$")


class Recorder:
    """Collects transcript events on a single timeline.

    Log lines are timestamped by docker, commands by the local clock, and a batch of
    log lines fetched after the fact can carry timestamps later than the wall clock of
    the scene being recorded. `offset` absorbs that: it only ever moves the timeline
    forward, so events stay ordered while the gaps between them stay real.
    """

    def __init__(self):
        self.events = []
        self.t0 = time.perf_counter()
        self.w0 = time.time()
        self.offset = 0.0
        self._last_t = 0.0

    def now(self):
        return time.perf_counter() - self.t0 + self.offset

    def at(self, t, kind, text):
        t = max(t, self._last_t)
        self._last_t = t
        self.offset = max(self.offset, t - (time.perf_counter() - self.t0))
        self.events.append({"t": round(t, 3), "kind": kind, "text": text})

    def at_wall(self, wall, kind, text):
        """Place a freshly-observed log line by its real wall-clock timestamp."""
        self.at(wall - self.w0 + self.offset, kind, text)

    def replay(self, rows, kind_of):
        """Append log lines that already happened, preserving the gaps between them.

        These are in the past, so their wall-clock times all sit behind the current
        timeline and at_wall would flatten them onto one instant. Anchoring the batch
        at `now` and keeping the relative offsets is what makes the backoff visible.
        """
        if not rows:
            return
        base, start = rows[0][0], self.now()
        for ts, line in rows:
            self.at(start + (ts - base), kind_of(line), line)

    def _add(self, kind, text):
        self.at(self.now(), kind, text)

    def comment(self, text):
        self._add("comment", text)

    def out(self, text, kind="out"):
        for line in str(text).splitlines():
            if line.strip():
                self._add(kind, line.rstrip())

    def run(self, argv, kind="out", echo=True, check=True):
        """Execute argv, record the command and its real stdout, return stdout."""
        if echo:
            self._add("cmd", " ".join(shlex.quote(a) for a in argv))
        proc = subprocess.run(argv, cwd=PROJECT_DIR, capture_output=True, text=True)
        if check and proc.returncode != 0:
            sys.exit(f"command failed ({proc.returncode}): {argv}\n{proc.stderr}")
        if echo:
            self.out(proc.stdout, kind)
        return proc.stdout


def curl_json(rec, argv, kind="out"):
    """Run a real curl command, record it, and return the parsed response."""
    raw = rec.run(argv, kind=kind)
    return json.loads(raw)


def api_get(path):
    """Out-of-band poll that is deliberately not recorded -- used to wait for state."""
    with urllib.request.urlopen(f"{API}{path}") as resp:
        return json.loads(resp.read())


def wait_for_status(job_id, wanted, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        job = api_get(f"/jobs/{job_id}")
        if job["status"] in wanted:
            return job
        time.sleep(0.25)
    sys.exit(f"job {job_id} never reached {wanted}")


def parse_ts(stamp):
    # docker emits nanoseconds; datetime only accepts microseconds
    stamp = re.sub(r"(\.\d{1,6})\d*Z$", r"\1+00:00", stamp)
    return datetime.fromisoformat(stamp).timestamp()


def worker_logs(since="60s", grep=None):
    """Return (timestamp, line) pairs in true chronological order.

    `docker compose logs` groups its output by container, so one job's retry ladder
    comes out interleaved across workers. Sorting on docker's own timestamps puts
    the lines back in the order the events actually happened.
    """
    out = subprocess.run(
        ["docker", "compose", "logs", "--no-log-prefix", "-t", "--since", since, "worker"],
        cwd=PROJECT_DIR, capture_output=True, text=True, check=True,
    ).stdout
    rows = []
    for raw in out.splitlines():
        match = LOG_RE.match(raw.rstrip())
        if not match:
            continue
        if grep and grep not in match.group(2):
            continue
        rows.append((parse_ts(match.group(1)), match.group(2)))
    rows.sort(key=lambda row: row[0])
    return rows


def wait_for_log(pattern, since="60s", timeout=30):
    """Block until a matching worker log line appears; return (timestamp, line)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        for ts, line in worker_logs(since=since):
            if pattern in line:
                return ts, line
        time.sleep(0.3)
    sys.exit(f"log line matching {pattern!r} never appeared")


def classify(line):
    """Colour a real worker log line by what it says."""
    if " done " in line or line.endswith(" done"):
        return "out_ok"
    if "reaped" in line or "retrying in" in line:
        return "out_warn"
    if "DLQ" in line or "exhausted" in line:
        return "out_err"
    return "out"


def post_body(payload):
    return json.dumps(payload, separators=(",", ":"))


# --------------------------------------------------------------------------
# scenes
# --------------------------------------------------------------------------

def scene_happy_path(rec):
    rec.comment("# 1. enqueue a job and watch it complete")
    job = curl_json(rec, [
        "curl", "-s", "-X", "POST", f"{API}/jobs",
        "-H", "Content-Type: application/json",
        "-d", post_body({"task": "send_email", "args": {"to": "user@example.com"}}),
    ])
    wait_for_status(job["id"], {"done"})
    rec.run(["curl", "-s", f"{API}/jobs/{job['id']}"], kind="out_ok")


def scene_retry_to_dlq(rec):
    rec.comment("# 2. a job that can never succeed: backoff, then the dead-letter queue")
    mark = time.time()
    job = curl_json(rec, [
        "curl", "-s", "-X", "POST", f"{API}/jobs",
        "-H", "Content-Type: application/json",
        "-d", post_body({"task": "send_email", "args": {}, "max_attempts": 3}),
    ])
    job_id = job["id"]
    wait_for_status(job_id, {"dead"}, timeout=60)

    since = f"{int(time.time() - mark) + 5}s"
    rec._add("cmd", f"docker compose logs --no-log-prefix worker | grep {job_id[:8]}")

    # Replay the ladder at the gaps it actually happened at, so the GIF shows the
    # backoff genuinely lengthening rather than a uniform scroll.
    rec.replay(worker_logs(since=since, grep=job_id), classify)
    return job_id


def scene_dlq_replay(rec, dead_id):
    rec.comment("# 3. inspect the dead-letter queue, then replay the job")
    rec.run(["curl", "-s", f"{API}/dlq"], kind="out_err")
    rec.run([
        "curl", "-s", "-X", "POST", f"{API}/dlq/{dead_id}/replay",
    ], kind="out_ok")


def scene_crash_recovery(rec):
    rec.comment("# 4. kill a worker mid-job -- the visibility timeout recovers it")
    mark = time.time()
    job = curl_json(rec, [
        "curl", "-s", "-X", "POST", f"{API}/jobs",
        "-H", "Content-Type: application/json",
        "-d", post_body({"task": "sleep_task", "args": {"seconds": 4}}),
    ])
    job_id = job["id"]

    # Find which worker claimed it. The bracketed id in the log line is the
    # container's hostname, which is also a valid `docker kill` target.
    claim_ts, claim = wait_for_log(f"running sleep_task ({job_id})", since="30s")
    rec.at_wall(claim_ts, classify(claim), claim)
    victim = re.match(r"\[([0-9a-f]+)\]", claim).group(1)

    rec.run(["docker", "kill", victim], kind="out")

    # The reaper only fires once the 5s lease expires, so this genuinely waits.
    reap_ts, reap = wait_for_log(f"reaped {job_id}", since="60s", timeout=40)
    rec.at_wall(reap_ts, classify(reap), reap)
    done_ts, done = wait_for_log(f"done {job_id}", since="60s", timeout=40)
    rec.at_wall(done_ts, classify(done), done)

    rec.run(["curl", "-s", f"{API}/jobs/{job_id}"], kind="out_ok")
    final = api_get(f"/jobs/{job_id}")
    rec.comment(f"#    -> recovered by another worker, ran {final['attempts']} times total")

    subprocess.run(["docker", "compose", "up", "-d", "--scale", "worker=3"],
                   cwd=PROJECT_DIR, capture_output=True, check=True)
    time.sleep(3)


def scene_throughput(rec):
    rec.comment("# 5. throughput scales with worker count (real benchmark run)")
    rec._add("cmd", "python scripts/benchmark.py 500")
    proc = subprocess.run(
        [sys.executable, "scripts/benchmark.py", "500"],
        cwd=PROJECT_DIR, capture_output=True, text=True,
    )
    if proc.returncode != 0:
        sys.exit(f"benchmark failed:\n{proc.stdout}\n{proc.stderr}")
    lines = [ln for ln in proc.stdout.splitlines() if ln.strip()]
    for i, line in enumerate(lines):
        rec.out(line, "out_ok" if i == len(lines) - 1 else "out")


def main():
    quick = "--quick" in sys.argv

    # Start from an empty database so the session is self-contained -- otherwise the
    # DLQ listing in scene 3 shows dead jobs left over from earlier runs.
    subprocess.run(["docker", "compose", "exec", "-T", "redis", "redis-cli", "FLUSHDB"],
                   cwd=PROJECT_DIR, capture_output=True, check=True)

    rec = Recorder()
    scene_happy_path(rec)
    dead_id = scene_retry_to_dlq(rec)
    scene_dlq_replay(rec, dead_id)
    scene_crash_recovery(rec)
    if not quick:
        scene_throughput(rec)

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps({
        "recorded_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "events": rec.events,
    }, indent=2)
    # newline="\n" so this committed artifact stays LF on Windows too, rather than being
    # written CRLF and then normalised back by .gitattributes on every commit.
    with open(OUT_PATH, "w", encoding="utf-8", newline="\n") as handle:
        handle.write(payload + "\n")
    print(f"wrote {OUT_PATH} ({len(rec.events)} events, {rec.events[-1]['t']:.1f}s)")


if __name__ == "__main__":
    main()
