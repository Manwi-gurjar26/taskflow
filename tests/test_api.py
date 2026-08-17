"""The HTTP contract: what callers are allowed to send and what they get back."""

import json
import time

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.redis_client import DLQ_KEY, QUEUE_KEY, task_key


@pytest.fixture
def client(r):
    """Depends on `r` so every API test also gets a flushed scratch database."""
    with TestClient(app) as test_client:
        yield test_client


def _finish(r, job_id, result):
    """Mark a job done the way a worker would, without running a worker."""
    r.hset(task_key(job_id), mapping={
        "status": "done", "attempts": 1, "result": json.dumps(result), "updated_at": time.time(),
    })


# ---------------------------------------------------------------- creating jobs

def test_create_returns_201_and_queues_the_id(client, r):
    resp = client.post("/jobs", json={"task": "send_email", "args": {"to": "a@b.com"}})

    assert resp.status_code == 201
    body = resp.json()
    assert body["status"] == "queued"
    assert body["attempts"] == 0
    assert body["max_attempts"] == 5
    assert r.lrange(QUEUE_KEY, 0, -1) == [body["id"]], "the id never reached the queue"


def test_the_record_exists_before_the_id_is_queued(client, r):
    """Ordering matters: a worker that pops an id must find data behind it."""
    body = client.post("/jobs", json={"task": "send_email", "args": {"to": "a@b.com"}}).json()
    queued_id = r.lrange(QUEUE_KEY, 0, -1)[0]
    assert r.exists(task_key(queued_id)), "id was queued without its hash being written"
    assert queued_id == body["id"]


def test_unknown_task_is_rejected(client, r):
    """The registry is the security boundary -- only names in it may ever run."""
    resp = client.post("/jobs", json={"task": "rm_minus_rf", "args": {}})

    assert resp.status_code == 400
    assert "unknown task" in resp.json()["detail"]
    assert r.llen(QUEUE_KEY) == 0, "a rejected job was queued anyway"


def test_max_attempts_must_be_a_number(client):
    resp = client.post("/jobs", json={"task": "send_email", "args": {}, "max_attempts": "five"})
    assert resp.status_code == 422


def test_max_attempts_can_be_overridden(client):
    body = client.post("/jobs", json={"task": "send_email", "args": {}, "max_attempts": 2}).json()
    assert body["max_attempts"] == 2


# ---------------------------------------------------------------- reading jobs

def test_missing_job_is_a_404(client):
    assert client.get("/jobs/nope").status_code == 404


def test_result_comes_back_as_an_object(client, r):
    """Regression test: this used to be an escaped string the caller had to re-parse."""
    job_id = client.post("/jobs", json={"task": "send_email", "args": {"to": "a@b.com"}}).json()["id"]
    _finish(r, job_id, {"sent_to": "a@b.com", "subject": "Hello"})

    result = client.get(f"/jobs/{job_id}").json()["result"]

    assert isinstance(result, dict), f"expected an object, got {type(result).__name__}: {result!r}"
    assert result == {"sent_to": "a@b.com", "subject": "Hello"}


def test_unfinished_job_has_a_null_result(client):
    """`null` and `{}` mean different things: not finished yet vs finished with nothing."""
    job_id = client.post("/jobs", json={"task": "send_email", "args": {"to": "a@b.com"}}).json()["id"]

    body = client.get(f"/jobs/{job_id}").json()

    assert body["result"] is None
    assert body["error"] is None


def test_args_survive_the_round_trip(client):
    args = {"to": "a@b.com", "subject": "Nested", "meta": {"retries": 2, "tags": ["x", "y"]}}
    job_id = client.post("/jobs", json={"task": "send_email", "args": args}).json()["id"]

    assert client.get(f"/jobs/{job_id}").json()["args"] == args


# ---------------------------------------------------------------- dead-letter queue

def test_dlq_lists_dead_jobs(client, r):
    job_id = client.post("/jobs", json={"task": "send_email", "args": {}}).json()["id"]
    r.hset(task_key(job_id), mapping={"status": "dead", "attempts": 5, "error": "boom"})
    r.lpush(DLQ_KEY, job_id)

    listed = client.get("/dlq").json()

    assert [job["id"] for job in listed] == [job_id]
    assert listed[0]["status"] == "dead"
    assert listed[0]["error"] == "boom"


def test_dlq_is_empty_by_default(client):
    assert client.get("/dlq").json() == []


def test_replay_resets_attempts_and_requeues(client, r):
    job_id = client.post("/jobs", json={"task": "send_email", "args": {}}).json()["id"]
    r.hset(task_key(job_id), mapping={"status": "dead", "attempts": 5, "error": "boom"})
    r.lpush(DLQ_KEY, job_id)
    r.delete(QUEUE_KEY)

    body = client.post(f"/dlq/{job_id}/replay").json()

    assert body["status"] == "queued"
    assert body["attempts"] == 0, "a replayed job must get a full fresh set of attempts"
    assert r.llen(DLQ_KEY) == 0, "job was left in the DLQ after replay"
    assert r.lrange(QUEUE_KEY, 0, -1) == [job_id]


def test_replaying_a_job_not_in_the_dlq_is_a_404(client, r):
    job_id = client.post("/jobs", json={"task": "send_email", "args": {}}).json()["id"]
    assert client.post(f"/dlq/{job_id}/replay").status_code == 404


def test_replay_can_only_happen_once(client, r):
    """LREM is the claim: two people clicking replay must not queue the job twice."""
    job_id = client.post("/jobs", json={"task": "send_email", "args": {}}).json()["id"]
    r.lpush(DLQ_KEY, job_id)
    r.delete(QUEUE_KEY)

    assert client.post(f"/dlq/{job_id}/replay").status_code == 200
    assert client.post(f"/dlq/{job_id}/replay").status_code == 404
    assert r.lrange(QUEUE_KEY, 0, -1) == [job_id]
