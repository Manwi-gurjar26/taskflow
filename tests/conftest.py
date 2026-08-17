"""Shared fixtures.

These tests run against a real Redis rather than a fake one, deliberately: the whole
design rests on Redis's own atomicity guarantees -- BRPOP handing an element to exactly
one caller, ZREM returning 1 only for the caller that removed it -- and a simulation
would not prove those hold.

Redis is reached over the port docker-compose publishes, on database 15 so a test run
can never touch the database the dev stack uses. Point TEST_REDIS_URL somewhere else to
override that.
"""

import json
import os
import time
import uuid

import pytest

os.environ["REDIS_URL"] = os.environ.get("TEST_REDIS_URL", "redis://localhost:6379/15")

import redis as redis_lib  # noqa: E402

from app.redis_client import get_redis, task_key  # noqa: E402


@pytest.fixture
def r():
    """A Redis connection on a scratch database, emptied before and after each test."""
    client = get_redis()
    try:
        client.ping()
    except redis_lib.ConnectionError:
        pytest.skip("redis unreachable -- start it with 'docker compose up -d redis'")

    db = client.connection_pool.connection_kwargs.get("db")
    if db in (0, None):
        pytest.fail(f"refusing to flush database {db!r} -- point TEST_REDIS_URL at a scratch db")

    client.flushdb()
    yield client
    client.flushdb()


@pytest.fixture
def make_job(r):
    """Write a job hash straight into Redis and return its id.

    Bypasses the API on purpose: the worker tests are about what `process` does with a
    job that already exists, and going through HTTP would couple them to the API.
    """
    def _make(task="ok_task", args=None, max_attempts=3, attempts=0, status="queued"):
        job_id = str(uuid.uuid4())
        now = time.time()
        r.hset(task_key(job_id), mapping={
            "id": job_id,
            "task": task,
            "args": json.dumps(args or {}),
            "status": status,
            "attempts": attempts,
            "max_attempts": max_attempts,
            "created_at": now,
            "updated_at": now,
            "result": "",
            "error": "",
        })
        return job_id
    return _make


@pytest.fixture
def register_task(monkeypatch):
    """Add a task to the registry for the duration of one test.

    Worker code holds a reference to the same TASK_REGISTRY dict, so setting a key here
    is visible to it, and monkeypatch removes the key again afterwards. Test tasks stay
    out of app/tasks.py this way.
    """
    from app.tasks import TASK_REGISTRY

    def _register(name, func):
        monkeypatch.setitem(TASK_REGISTRY, name, func)
        return name
    return _register


@pytest.fixture
def job_of(r):
    """Read a job hash back as a plain dict."""
    def _read(job_id):
        return r.hgetall(task_key(job_id))
    return _read
