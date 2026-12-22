"""Worker integration tests using PostgreSQL and Redis Streams."""
import os
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from uuid import uuid4

import pytest
from redis import Redis
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import SQLAlchemyError

from agent_platform.config import Settings
from agent_platform.contracts import ExecutionSuccess, RunInput, RunStatus
from agent_platform.storage import PostgresRunStore
from agent_platform.storage.schema import outbox, runs
from agent_platform.worker.consumer import Worker
from agent_platform.worker.executor import DeterministicExecutor
from test_storage import engine


@pytest.fixture
def worker_env(engine):
    url = os.getenv("AGENT_TEST_REDIS_URL")
    if not url:
        pytest.skip("set AGENT_TEST_REDIS_URL for Worker integration tests")
    redis = Redis.from_url(url, socket_timeout=5, socket_connect_timeout=5)
    settings = Settings(
        redis_stream=f"test:worker:{uuid4()}", redis_consumer_group="workers",
        lease_seconds=1, retry_delay_seconds=1,
    )
    store = PostgresRunStore(engine)
    worker = Worker(store, redis, DeterministicExecutor(), settings, "worker-1")
    try:
        yield worker, store, redis, settings
    finally:
        redis.delete(settings.redis_stream)
        redis.close()


def publish_outbox(engine, redis, stream, run_id):
    with engine.connect() as connection:
        events = connection.execute(
            select(outbox).where(outbox.c.run_id == run_id).order_by(outbox.c.created_at)
        ).mappings().all()
    return redis.xadd(stream, {"run_id": str(run_id), "event_id": str(events[-1]["id"])})


def force_due(engine, run_id, column):
    with engine.begin() as connection:
        connection.execute(update(runs).where(runs.c.id == run_id).values(
            {column: func.clock_timestamp() - text("interval '1 second'")}
        ))


@pytest.mark.parametrize("task, status", [("echo", RunStatus.SUCCEEDED), ("fail", RunStatus.FAILED)])
def test_deterministic_terminal_outcomes(worker_env, engine, task, status):
    worker, store, redis, settings = worker_env
    run = store.create(RunInput(task=task, payload={"value": 42}))
    publish_outbox(engine, redis, settings.redis_stream, run.id)
    worker.poll_once()
    saved = store.get(run.id)
    assert saved.status == status and saved.attempt == 1
    assert saved.finished_at is not None
    if task == "echo":
        assert saved.result == {"value": 42}
    else:
        assert saved.error.code == "task_failed"
    assert redis.xpending(settings.redis_stream, settings.redis_consumer_group)["pending"] == 0


def test_retry_and_schedule(worker_env, engine):
    worker, store, redis, settings = worker_env
    run = store.create(RunInput(task="retry", payload={"ok": True}))
    publish_outbox(engine, redis, settings.redis_stream, run.id)
    worker.poll_once()
    assert store.get(run.id).status == RunStatus.RETRYING
    force_due(engine, run.id, runs.c.next_attempt_at)
    worker.sweep()
    assert store.get(run.id).status == RunStatus.QUEUED
    publish_outbox(engine, redis, settings.redis_stream, run.id)
    worker.poll_once()
    saved = store.get(run.id)
    assert saved.status == RunStatus.SUCCEEDED and saved.attempt == 2
    assert saved.result == {"ok": True}


def test_retry_limit(worker_env, engine):
    worker, store, redis, settings = worker_env
    worker.settings = settings.model_copy(update={"max_attempts": 1})
    run = store.create(RunInput(task="retry"))
    publish_outbox(engine, redis, settings.redis_stream, run.id)
    worker.poll_once()
    assert store.get(run.id).status == RunStatus.FAILED


def test_block_and_resume(worker_env, engine):
    worker, store, redis, settings = worker_env
    run = store.create(RunInput(task="block", payload={"ok": True}))
    publish_outbox(engine, redis, settings.redis_stream, run.id)
    worker.poll_once()
    assert store.get(run.id).status == RunStatus.BLOCKED
    store.resume(run.id)
    publish_outbox(engine, redis, settings.redis_stream, run.id)
    worker.poll_once()
    assert store.get(run.id).status == RunStatus.SUCCEEDED
    assert store.get(run.id).attempt == 2


def test_duplicate_messages_two_workers_and_heartbeat(worker_env, engine, monkeypatch):
    worker, store, redis, settings = worker_env
    began = Event()
    release = Event()
    renewed = Event()
    renew = store.renew

    def tracked_renew(*args):
        result = renew(*args)
        if result:
            renewed.set()
        return result

    monkeypatch.setattr(store, "renew", tracked_renew)

    class LongExecutor:
        def execute(self, input, attempt):
            began.set()
            assert release.wait(5)
            return ExecutionSuccess(result=input.payload)

    worker.executor = LongExecutor()
    other = Worker(store, redis, DeterministicExecutor(), settings, "worker-2")
    run = store.create(RunInput(task="echo"))
    publish_outbox(engine, redis, settings.redis_stream, run.id)
    publish_outbox(engine, redis, settings.redis_stream, run.id)
    with ThreadPoolExecutor(max_workers=2) as pool:
        future = pool.submit(worker.poll_once)
        try:
            assert began.wait(5)
            other.poll_once()
            assert store.get(run.id).status == RunStatus.RUNNING
            assert renewed.wait(5)
        finally:
            release.set()
        future.result(timeout=5)
    assert store.get(run.id).status == RunStatus.SUCCEEDED
    assert store.get(run.id).attempt == 1
    assert redis.xpending(settings.redis_stream, settings.redis_consumer_group)["pending"] == 0


def test_expired_execution_and_pending_recovery(worker_env, engine):
    worker, store, redis, settings = worker_env
    run = store.create(RunInput(task="echo"))
    message = publish_outbox(engine, redis, settings.redis_stream, run.id)

    class InterruptedExecutor:
        def execute(self, input, attempt):
            raise KeyboardInterrupt

    worker.executor = InterruptedExecutor()
    with pytest.raises(KeyboardInterrupt):
        worker.poll_once()
    assert store.get(run.id).status == RunStatus.RUNNING
    assert redis.xpending(settings.redis_stream, settings.redis_consumer_group)["pending"] == 1
    force_due(engine, run.id, runs.c.claim_expires_at)
    redis.xclaim(settings.redis_stream, settings.redis_consumer_group, "worker-1",
                 min_idle_time=0, message_ids=[message], idle=2000, justid=True)
    other = Worker(store, redis, DeterministicExecutor(), settings, "worker-2")
    other.poll_once()
    saved = store.get(run.id)
    assert saved.status == RunStatus.FAILED and saved.error.code == "execution_uncertain"
    assert saved.attempt == 1
    assert redis.xpending(settings.redis_stream, settings.redis_consumer_group)["pending"] == 0


def test_database_error_keeps_pending_until_reclaim(worker_env, engine, monkeypatch):
    worker, store, redis, settings = worker_env
    run = store.create(RunInput(task="echo"))
    message = publish_outbox(engine, redis, settings.redis_stream, run.id)

    def fail_claim(*args):
        raise SQLAlchemyError("database unavailable")

    with monkeypatch.context() as patch:
        patch.setattr(store, "claim", fail_claim)
        with pytest.raises(SQLAlchemyError):
            worker.poll_once()
    assert redis.xpending(settings.redis_stream, settings.redis_consumer_group)["pending"] == 1
    redis.xclaim(settings.redis_stream, settings.redis_consumer_group, "worker-1",
                 min_idle_time=0, message_ids=[message], idle=2000, justid=True)
    worker.poll_once()
    assert store.get(run.id).status == RunStatus.SUCCEEDED
    assert redis.xpending(settings.redis_stream, settings.redis_consumer_group)["pending"] == 0


def test_invalid_messages_are_acknowledged(worker_env):
    worker, _, redis, settings = worker_env
    redis.xadd(settings.redis_stream, {"run_id": "not-a-uuid"})
    worker.poll_once()
    assert redis.xpending(settings.redis_stream, settings.redis_consumer_group)["pending"] == 0
