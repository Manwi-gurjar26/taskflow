"""The three failure machines: retries, the dead-letter queue, and crash recovery."""

import json
import threading
import time

from app.redis_client import DELAYED_KEY, DLQ_KEY, INFLIGHT_KEY, QUEUE_KEY, get_redis, task_key
from app.worker import (
    VISIBILITY_TIMEOUT_SECONDS,
    process,
    reap_expired_inflight,
    requeue_due_retries,
)


def _ok(**kwargs):
    return {"handled": True, **kwargs}


def _boom(**kwargs):
    raise RuntimeError("downstream is down")


# ---------------------------------------------------------------- happy path

def test_success_marks_done_and_stores_the_result(r, make_job, register_task, job_of):
    register_task("ok_task", _ok)
    job_id = make_job(task="ok_task", args={"who": "alice"})

    process(r, job_id)

    job = job_of(job_id)
    assert job["status"] == "done"
    assert job["attempts"] == "1"
    assert json.loads(job["result"]) == {"handled": True, "who": "alice"}
    assert job["error"] == ""


def test_job_is_leased_while_it_runs(r, make_job, register_task):
    """The in-flight entry must exist *during* execution, not just be written after.

    That entry is the only thing standing between a worker dying mid-job and the job
    being lost forever, so its lifetime is the property worth pinning down.
    """
    seen = {}

    def _peek(**kwargs):
        seen["deadline"] = r.zscore(INFLIGHT_KEY, job_id)
        seen["status"] = r.hget(task_key(job_id), "status")
        return {}

    register_task("peek_task", _peek)
    job_id = make_job(task="peek_task")

    before = time.time()
    process(r, job_id)

    assert seen["status"] == "running"
    assert seen["deadline"] is not None, "job was not in the in-flight set while running"
    assert before + VISIBILITY_TIMEOUT_SECONDS <= seen["deadline"] <= time.time() + VISIBILITY_TIMEOUT_SECONDS


def test_lease_is_released_on_success(r, make_job, register_task):
    register_task("ok_task", _ok)
    process(r, make_job(task="ok_task"))
    assert r.zcard(INFLIGHT_KEY) == 0


def test_lease_is_released_on_failure(r, make_job, register_task):
    """The release lives in a `finally`, so a raising task must not leak a lease.

    A leaked lease would be reaped later and the job would run a second time for no
    reason at all.
    """
    register_task("boom_task", _boom)
    process(r, make_job(task="boom_task"))
    assert r.zcard(INFLIGHT_KEY) == 0


# ---------------------------------------------------------------- retries

def test_failure_schedules_a_retry_in_the_future(r, make_job, register_task, job_of):
    register_task("boom_task", _boom)
    job_id = make_job(task="boom_task", max_attempts=3)

    process(r, job_id)

    job = job_of(job_id)
    assert job["status"] == "retrying"
    assert job["attempts"] == "1"
    assert "downstream is down" in job["error"]
    assert r.zscore(DELAYED_KEY, job_id) > time.time(), "retry was not scheduled ahead of now"
    assert r.llen(DLQ_KEY) == 0


def test_requeue_moves_only_jobs_whose_time_has_come(r, make_job):
    due = make_job()
    not_due = make_job()
    r.zadd(DELAYED_KEY, {due: time.time() - 1, not_due: time.time() + 300})

    requeue_due_retries(r)

    assert r.lrange(QUEUE_KEY, 0, -1) == [due]
    assert r.zscore(DELAYED_KEY, not_due) is not None, "a future retry was requeued early"
    assert r.hget(task_key(due), "status") == "queued"


# ---------------------------------------------------------------- dead-letter queue

def test_dlq_receives_the_job_on_the_last_attempt_and_not_before(r, make_job, register_task, job_of):
    """The off-by-one that matters: 3 attempts means 3 runs, then the DLQ."""
    register_task("boom_task", _boom)
    job_id = make_job(task="boom_task", max_attempts=3)

    process(r, job_id)
    assert r.llen(DLQ_KEY) == 0, "gave up after 1 of 3 attempts"
    process(r, job_id)
    assert r.llen(DLQ_KEY) == 0, "gave up after 2 of 3 attempts"
    process(r, job_id)

    assert r.lrange(DLQ_KEY, 0, -1) == [job_id]
    job = job_of(job_id)
    assert job["status"] == "dead"
    assert job["attempts"] == "3"
    assert r.zscore(DELAYED_KEY, job_id) is None, "a dead job should not also be scheduled to retry"


def test_terminal_states_clear_a_pending_retry(r, make_job, register_task):
    """A finished job must not still be scheduled to run again.

    Reachable whenever a task overruns its visibility timeout: a second worker reaps
    and reschedules the job while the first is still working, so the first can reach a
    terminal state with someone else's delayed entry already in place. If that entry
    survived, it would come due and re-run a job that is already done or already dead.
    """
    register_task("ok_task", _ok)
    register_task("boom_task", _boom)

    done_id = make_job(task="ok_task")
    r.zadd(DELAYED_KEY, {done_id: time.time() + 300})
    process(r, done_id)
    assert r.zscore(DELAYED_KEY, done_id) is None, "a completed job is still scheduled to retry"

    dead_id = make_job(task="boom_task", max_attempts=1)
    r.zadd(DELAYED_KEY, {dead_id: time.time() + 300})
    process(r, dead_id)
    assert r.zscore(DELAYED_KEY, dead_id) is None, "a dead job is still scheduled to retry"
    assert r.lrange(DLQ_KEY, 0, -1) == [dead_id]


def test_full_retry_cycle_ends_in_the_dlq(r, make_job, register_task, job_of):
    """Drive the real cycle, not just `process` in isolation.

    fail -> delayed -> requeued -> fail -> ... -> dead. The backoff is skipped by
    dragging each scheduled time into the past, which is what makes this run in
    milliseconds instead of seconds.
    """
    register_task("boom_task", _boom)
    job_id = make_job(task="boom_task", max_attempts=4)

    runs = 0
    r.lpush(QUEUE_KEY, job_id)
    while r.llen(QUEUE_KEY):
        assert r.brpop(QUEUE_KEY, timeout=1)[1] == job_id
        process(r, job_id)
        runs += 1
        if r.zscore(DELAYED_KEY, job_id) is not None:
            r.zadd(DELAYED_KEY, {job_id: time.time() - 1})
            requeue_due_retries(r)

    assert runs == 4
    assert r.lrange(DLQ_KEY, 0, -1) == [job_id]
    assert job_of(job_id)["status"] == "dead"


# ---------------------------------------------------------------- crash recovery

def test_expired_lease_is_requeued(r, make_job, job_of):
    """A worker that died holding a job leaves its lease behind with a past deadline."""
    job_id = make_job(status="running", attempts=1)
    r.zadd(INFLIGHT_KEY, {job_id: time.time() - 1})

    reap_expired_inflight(r)

    assert r.lrange(QUEUE_KEY, 0, -1) == [job_id]
    assert r.zcard(INFLIGHT_KEY) == 0
    assert job_of(job_id)["status"] == "queued"


def test_live_lease_is_left_alone(r, make_job):
    """A worker still inside its deadline must not have its job taken away."""
    job_id = make_job(status="running", attempts=1)
    r.zadd(INFLIGHT_KEY, {job_id: time.time() + 300})

    reap_expired_inflight(r)

    assert r.llen(QUEUE_KEY) == 0, "a job still being worked on was requeued"
    assert r.zcard(INFLIGHT_KEY) == 1


class StaleReader:
    """A client whose sorted-set read keeps reporting an entry someone else already took.

    Every worker spends a moment in exactly this state: it has read the expired set, and
    before it can act another worker may have claimed the entry out from under it.
    Racing real threads does not reliably reproduce that window -- the reads and writes
    are a few microseconds apart on localhost, so the threads usually just take turns and
    the test passes even with the guard removed. Faking the stale read makes the
    contention deterministic, so the assertion actually holds the guard in place.
    """

    def __init__(self, client, stale_ids):
        self._client = client
        self._stale_ids = stale_ids

    def zrangebyscore(self, *args, **kwargs):
        return self._stale_ids

    def __getattr__(self, name):
        return getattr(self._client, name)


def test_only_one_reaper_requeues_when_every_worker_sees_the_entry(r, make_job):
    """The claim that holds the whole design together.

    Every worker reaps, so eight of them can see the same expired lease. Only the one
    whose ZREM returns 1 may requeue it -- the removal *is* the lock. Without that guard
    this job would be pushed onto the queue eight times and run eight times.
    """
    job_id = make_job(status="running", attempts=1)
    r.zadd(INFLIGHT_KEY, {job_id: time.time() - 1})
    all_see_it = StaleReader(r, [job_id])

    for _ in range(8):
        reap_expired_inflight(all_see_it)

    assert r.lrange(QUEUE_KEY, 0, -1) == [job_id], "job was requeued more than once"
    assert r.zcard(INFLIGHT_KEY) == 0


def test_only_one_worker_releases_a_due_retry(r, make_job):
    """Same claim, same guard, on the delayed set instead of the in-flight set."""
    job_id = make_job()
    r.zadd(DELAYED_KEY, {job_id: time.time() - 1})
    all_see_it = StaleReader(r, [job_id])

    for _ in range(8):
        requeue_due_retries(all_see_it)

    assert r.lrange(QUEUE_KEY, 0, -1) == [job_id], "retry was requeued more than once"


def test_concurrent_reaping_does_not_error(r, make_job):
    """A smoke test on real threads: many workers reaping at once must not raise.

    Deliberately not asserting exactly-once here -- see StaleReader for why threads
    cannot be relied on to hit the contended window.
    """
    workers = 8
    for _ in range(20):
        r.zadd(INFLIGHT_KEY, {make_job(status="running"): time.time() - 1})

    start = threading.Barrier(workers)
    errors = []

    def reap():
        client = get_redis()
        client.ping()  # force the connection open before the barrier, not after
        try:
            start.wait(timeout=5)
            reap_expired_inflight(client)
        except Exception as exc:  # noqa: BLE001 - surfaced by the assertion below
            errors.append(exc)

    threads = [threading.Thread(target=reap) for _ in range(workers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)

    assert not errors, f"reaper raised under concurrency: {errors}"
    assert r.llen(QUEUE_KEY) == 20, "every expired job should be requeued exactly once"
    assert r.zcard(INFLIGHT_KEY) == 0


# ---------------------------------------------------------------- odds and ends

def test_unknown_job_id_is_ignored(r):
    """The reaper can requeue an id whose hash has been evicted; that must not crash."""
    process(r, "does-not-exist")


def test_queue_hands_a_job_to_exactly_one_worker(r, make_job):
    """BRPOP is why no lock is needed on the main queue."""
    job_id = make_job()
    r.lpush(QUEUE_KEY, job_id)

    first = r.brpop(QUEUE_KEY, timeout=1)
    second = r.brpop(QUEUE_KEY, timeout=1)

    assert first[1] == job_id
    assert second is None, "the same job was popped twice"
