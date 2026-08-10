import json
import os
import random
import time
import uuid

from app.redis_client import DELAYED_KEY, DLQ_KEY, INFLIGHT_KEY, QUEUE_KEY, get_redis, task_key
from app.tasks import TASK_REGISTRY

WORKER_ID = os.environ.get("HOSTNAME", str(uuid.uuid4())[:8])
MAX_BACKOFF_SECONDS = 30
VISIBILITY_TIMEOUT_SECONDS = int(os.environ.get("VISIBILITY_TIMEOUT_SECONDS", 5))


def process(r, job_id: str) -> None:
    key = task_key(job_id)
    data = r.hgetall(key)
    if not data:
        return

    func = TASK_REGISTRY[data["task"]]
    args = json.loads(data["args"])
    attempts = int(data["attempts"]) + 1
    max_attempts = int(data["max_attempts"])
    r.hset(key, mapping={"status": "running", "attempts": attempts, "updated_at": time.time()})
    r.zadd(INFLIGHT_KEY, {job_id: time.time() + VISIBILITY_TIMEOUT_SECONDS})
    print(f"[{WORKER_ID}] running {data['task']} ({job_id}) attempt {attempts}/{max_attempts}")

    try:
        result = func(**args)
        r.hset(key, mapping={"status": "done", "result": json.dumps(result), "updated_at": time.time()})
        print(f"[{WORKER_ID}] done {job_id}")
    except Exception as exc:
        if attempts < max_attempts:
            delay = min(2 ** (attempts - 1), MAX_BACKOFF_SECONDS) + random.uniform(0, 0.5)
            r.zadd(DELAYED_KEY, {job_id: time.time() + delay})
            r.hset(key, mapping={"status": "retrying", "error": str(exc), "updated_at": time.time()})
            print(f"[{WORKER_ID}] failed {job_id}: {exc} -- retrying in {delay:.1f}s")
        else:
            r.hset(key, mapping={"status": "dead", "error": str(exc), "updated_at": time.time()})
            r.lpush(DLQ_KEY, job_id)
            print(f"[{WORKER_ID}] failed {job_id}: {exc} -- attempts exhausted, moved to DLQ")
    finally:
        r.zrem(INFLIGHT_KEY, job_id)


def requeue_due_retries(r) -> None:
    due = r.zrangebyscore(DELAYED_KEY, 0, time.time())
    for job_id in due:
        if r.zrem(DELAYED_KEY, job_id):
            r.lpush(QUEUE_KEY, job_id)
            r.hset(task_key(job_id), mapping={"status": "queued", "updated_at": time.time()})


def reap_expired_inflight(r) -> None:
    expired = r.zrangebyscore(INFLIGHT_KEY, 0, time.time())
    for job_id in expired:
        if r.zrem(INFLIGHT_KEY, job_id):
            r.lpush(QUEUE_KEY, job_id)
            r.hset(task_key(job_id), mapping={"status": "queued", "updated_at": time.time()})
            print(f"[{WORKER_ID}] reaped {job_id} -- visibility timeout expired, requeued")


def main() -> None:
    r = get_redis()
    print(f"[{WORKER_ID}] worker started, waiting for jobs on '{QUEUE_KEY}'")
    while True:
        requeue_due_retries(r)
        reap_expired_inflight(r)
        popped = r.brpop(QUEUE_KEY, timeout=1)
        if popped is None:
            continue
        _, job_id = popped
        process(r, job_id)


if __name__ == "__main__":
    main()
