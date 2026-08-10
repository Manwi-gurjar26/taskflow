import os

import redis

QUEUE_KEY = "taskflow:queue"
DELAYED_KEY = "taskflow:delayed"
DLQ_KEY = "taskflow:dlq"
INFLIGHT_KEY = "taskflow:inflight"


def task_key(job_id: str) -> str:
    return f"taskflow:task:{job_id}"


def get_redis() -> redis.Redis:
    url = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
    return redis.from_url(url, decode_responses=True)
