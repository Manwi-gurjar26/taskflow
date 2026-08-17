import json
import time
import uuid

from fastapi import FastAPI, HTTPException

from app.models import JobCreate, JobStatus
from app.redis_client import DLQ_KEY, QUEUE_KEY, get_redis, task_key
from app.tasks import TASK_REGISTRY

app = FastAPI(title="TaskFlow")
r = get_redis()


@app.post("/jobs", response_model=JobStatus, status_code=201)
def create_job(job: JobCreate):
    if job.task not in TASK_REGISTRY:
        raise HTTPException(400, f"unknown task '{job.task}'")

    job_id = str(uuid.uuid4())
    now = time.time()
    r.hset(
        task_key(job_id),
        mapping={
            "id": job_id,
            "task": job.task,
            "args": json.dumps(job.args),
            "status": "queued",
            "attempts": 0,
            "max_attempts": job.max_attempts,
            "created_at": now,
            "updated_at": now,
            "result": "",
            "error": "",
        },
    )
    r.lpush(QUEUE_KEY, job_id)
    return _load_job(job_id)


@app.get("/jobs/{job_id}", response_model=JobStatus)
def get_job(job_id: str):
    job = _load_job(job_id)
    if job is None:
        raise HTTPException(404, "job not found")
    return job


@app.get("/dlq", response_model=list[JobStatus])
def list_dlq():
    return [_load_job(job_id) for job_id in r.lrange(DLQ_KEY, 0, -1)]


@app.post("/dlq/{job_id}/replay", response_model=JobStatus)
def replay_dlq(job_id: str):
    if not r.lrem(DLQ_KEY, 0, job_id):
        raise HTTPException(404, "job not found in DLQ")
    r.hset(task_key(job_id), mapping={"status": "queued", "attempts": 0, "updated_at": time.time()})
    r.lpush(QUEUE_KEY, job_id)
    return _load_job(job_id)


def _load_job(job_id: str) -> JobStatus | None:
    data = r.hgetall(task_key(job_id))
    if not data:
        return None
    # Redis hash values are strings, so args and result both round-trip through JSON.
    # An unfinished job stores result as "", which reads back as None rather than {}.
    return JobStatus(
        id=data["id"],
        task=data["task"],
        args=json.loads(data["args"]),
        status=data["status"],
        attempts=int(data["attempts"]),
        max_attempts=int(data["max_attempts"]),
        created_at=float(data["created_at"]),
        updated_at=float(data["updated_at"]),
        result=json.loads(data["result"]) if data.get("result") else None,
        error=data.get("error") or None,
    )
