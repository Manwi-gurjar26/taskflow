# TaskFlow

A Redis-backed distributed task queue in Python with at-least-once delivery, exponential-backoff retries, a dead-letter queue, and visibility-timeout crash recovery.

![recorded session: enqueue, retry with backoff, DLQ replay, crash recovery, throughput scaling](docs/demo.gif)

*A real session against a running stack — every command was executed and every output line is verbatim, including the backoff genuinely lengthening from 1.3s to 2.3s and the 5-second visibility timeout elapsing before the reap. Reproduce it with `python scripts/record_demo.py && python scripts/make_demo_gif.py`; the captured transcript is committed at [`docs/demo-session.json`](docs/demo-session.json).*

## The problem

Background jobs fail in ways a naive queue doesn't handle: a worker crashes mid-job, a job fails repeatedly and needs to stop retrying forever, a burst of retries all fire at once and stampede the downstream service. TaskFlow exists to handle exactly those cases, not just the happy path of "push a job, pop a job."

## Results

| Metric | Value |
|---|---|
| Throughput (8 workers) | 44.2 jobs/sec |
| Throughput (4 workers) | 21.8 jobs/sec |
| Throughput (1 worker) | 5.5 jobs/sec |
| Enqueue latency (p50) | 5.18 ms |
| Enqueue latency (p99) | 13.96 ms |
| Crash recovery | Verified: worker killed mid-job, reaped 5.4s later by another worker, completed 4.0s after that with `attempts: 2` |

Benchmarked with `scripts/benchmark.py`, 500 jobs per run, against the `send_email` mock task (~0.05–0.3s execution time). Both the numbers above and the GIF come from the same recorded session.

**Read the throughput number carefully.** It is bounded by the mock task, not by the queue: `send_email` sleeps ~0.175s on average, so 8 workers have a theoretical ceiling near 45.7 jobs/sec and this run reached 44.2 — 97% of it. What the benchmark actually demonstrates is that scaling stays near-linear (4.0x at 4 workers, 8.0x at 8), which means Redis is nowhere near being the bottleneck. Measuring the queue's own ceiling would need a no-op task.

## Quick start

```bash
docker compose up -d --build --scale worker=3
curl -X POST localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{"task":"send_email","args":{"to":"user@example.com"}}'
```

The response includes a job `id`. Check its status:

```bash
curl localhost:8000/jobs/<id>
```

Available tasks (see `app/tasks.py`): `send_email`, `resize_image`, `sleep_task`.

## Tests

```bash
docker compose run --rm tests
```

42 tests, ~2 seconds, against a **real Redis rather than a fake one**. That is deliberate: the design rests on Redis's own atomicity guarantees — `BRPOP` handing an element to exactly one caller, `ZREM` returning 1 only for the caller that removed it — and a simulation would not prove those hold. They run on database 15, so a test run can never flush the database the stack is using.

| Area | What is pinned down |
|---|---|
| Backoff curve | Delay doubles per attempt, caps at 30s, and the jitter is actually applied |
| Retries | A failure is scheduled ahead of now; only jobs whose time has come get requeued |
| Dead-letter queue | The job arrives on attempt N and not N−1; a dead job is not also left scheduled to retry |
| Crash recovery | An expired lease is requeued, a live one is left alone, and the lease is released even when the task raises |
| The atomic claim | When every worker sees the same expired entry, exactly one of them requeues it |
| API contract | Unknown task → 400, `result` is an object not a string, replay resets attempts and can only succeed once |

**The suite is mutation-tested**, because a green suite proves nothing on its own:

```bash
python scripts/mutate.py
```

That breaks 13 guarantees one at a time — drops the `ZREM` claim guard, shifts the DLQ comparison off by one, removes the `finally` that releases a lease, strips the jitter — and reports whether the suite noticed. All 13 are currently caught. It restores every file in a `finally` and re-checks the baseline at the end.

Writing these found a real bug: a job could reach the DLQ while still holding a pending entry in `taskflow:delayed`, which would later come due and re-run a job already declared dead. Reachable whenever a task overruns its visibility timeout and a second worker reaps it mid-flight. Both terminal states now clear the delayed entry.

To iterate faster, run them on the host instead. Use a virtual environment — `requirements-dev.txt` pins the same versions the image uses, so installing it into a system Python will happily downgrade whatever you already had there:

```bash
python -m venv .venv
. .venv/bin/activate          # Windows: .venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
docker compose up -d redis    # the suite needs redis on localhost:6379
pytest
```

## How it works

```
POST /jobs ──► FastAPI ──► Redis hash (task state) + LPUSH taskflow:queue
                                          │
                                          ▼
                              Worker: BRPOP taskflow:queue
                                          │
                          ┌───────────────┼────────────────┐
                          ▼               ▼                ▼
                       success         retryable        exhausted
                          │             failure          failure
                          ▼               ▼                ▼
                        done      ZADD taskflow:delayed   DLQ
                                  (backoff + jitter)   (taskflow:dlq)
```

Every job is a Redis hash (`taskflow:task:<id>`) holding its status, attempt count, args, and result/error. The queue itself is a Redis list: `LPUSH` to enqueue, `BRPOP` to dequeue (blocking, so idle workers don't busy-wait).

On top of that core loop, every worker runs the same two maintenance checks each iteration, before blocking on `BRPOP` again:

1. **`requeue_due_retries`** — scans `taskflow:delayed` (a sorted set scored by "ready at" time) for jobs whose backoff has elapsed, and pushes them back onto the main queue.
2. **`reap_expired_inflight`** — scans `taskflow:inflight` (a sorted set scored by "deadline") for jobs whose visibility timeout expired, meaning the worker that claimed them likely died, and pushes them back onto the queue.

There is no separate scheduler or reaper process — every worker does both jobs. This means the system stays available even if workers crash, since any surviving worker can reap for a dead one.

## Design decisions

**Why a Redis list instead of Postgres or a message broker like RabbitMQ?**
`LPUSH`/`BRPOP` gives a blocking pop for free — a worker with no work available sleeps in the Redis call instead of polling. The tradeoff is durability: Redis is memory-resident, so a Redis crash without AOF/RDB persistence loses in-flight jobs. For a weekend project that's an acceptable tradeoff; at scale I'd either enable Redis persistence or move to a broker built for it (e.g., SQS, RabbitMQ with disk-backed queues).

**Why no dedicated scheduler/reaper process?**
Delayed retries and crash recovery both reduce to the same pattern: a sorted set scored by "when this becomes actionable," with an atomic `ZREM`-to-claim so two workers checking the same entry can't both requeue it. Running this check inside every worker's loop means there's no single point of failure — if I ran it as one separate process, that process becoming unavailable would silently stop all retries and crash recovery. The tradeoff is a small amount of duplicated Redis traffic (every worker polls both sorted sets roughly once a second).

**Why does a reaped job still count against `max_attempts`?**
The attempt counter increments when a job *starts* processing, not only on failure. That's deliberate: if a job's `attempts` didn't increment on a crash-recovery reap, a job that reliably OOM-kills its worker (or otherwise crashes it) would loop through the reaper forever. Counting it as an attempt means it eventually lands in the DLQ instead, where a human has to look at it.

**Why is the visibility timeout a fixed 5 seconds?**
This is the one design decision with a real, demonstrated tradeoff: set it too low and a legitimately slow job gets reaped and double-executed by a second worker while the first is still running; set it too high and a genuine crash takes longer to recover from. 5 seconds works because the mock tasks in this repo finish well under that. A production system would need either a per-task-type timeout or a heartbeat mechanism where a worker periodically extends the deadline on a job it's still actively running (the same approach SQS uses with `ChangeMessageVisibility`) — see below.

**Why exponential backoff with jitter, capped at 30s?**
Fixed-interval retries on a downstream outage cause every failed job to retry at the same instant, which can re-trigger the outage. `min(2^(attempts-1), 30) + random(0, 0.5)` spreads retries out and caps the wait so a job doesn't end up waiting minutes between attempts.

## What I'd do differently at scale

- **True heartbeats instead of a fixed visibility timeout.** A worker on a long job should extend its own deadline periodically; right now a job that legitimately runs longer than 5 seconds risks double execution. This is the single biggest correctness gap in the current design.
- **This is at-least-once, not exactly-once.** If a worker crashes *after* a task's side effect completes but *before* the `done` write reaches Redis, the reaper will still requeue it and it will run again. The demo in this README shows a clean crash-before-completion case; a task with non-idempotent side effects (e.g., actually sending an email) needs its own idempotency key to be safe under this model.
- **Redis clocks are local, not centralized.** Delayed-retry and visibility-timeout scores are computed from each worker's own clock. On one Docker host that's fine; across multiple hosts, clock skew would throw off timing. I'd switch to Redis's own `TIME` command as the clock source.
- **Persistence.** The `redis` service in `docker-compose.yml` has no mounted volume, so `docker compose down` (or a container replacement) wipes all queued and in-flight jobs even though the image's default RDB snapshotting is on.
- **Priority queues and scheduled/cron jobs**, and Prometheus metrics + a Grafana dashboard for observability into queue depth, retry rate, and DLQ size over time.
