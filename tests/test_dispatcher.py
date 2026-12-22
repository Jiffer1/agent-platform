"""Outbox dispatcher acceptance tests against PostgreSQL and Redis."""
import os
import socket
from uuid import uuid4

import pytest
from redis import Redis
from sqlalchemy import func, select, text, update

from agent_platform.contracts import ExecutionSuccess, RunInput, RunStatus
from agent_platform.dispatcher.publisher import OutboxDispatcher
from agent_platform.storage import PostgresOutboxStore, PostgresRunStore
from agent_platform.storage.schema import outbox
from test_storage import engine


@pytest.fixture
def redis_stream():
    url = os.getenv("AGENT_TEST_REDIS_URL")
    if not url:
        pytest.skip("set AGENT_TEST_REDIS_URL for Redis integration tests")
    redis = Redis.from_url(url, decode_responses=True, socket_timeout=2, socket_connect_timeout=2)
    stream = f"agent:test:dispatcher:{uuid4().hex}"
    try:
        assert redis.ping()
        yield redis, stream
    finally:
        redis.delete(stream)
        redis.close()


def event_for_run(engine, run_id):
    with engine.connect() as connection:
        return connection.execute(
            select(outbox).where(outbox.c.run_id == run_id)
        ).mappings().one()


def test_dispatcher_publishes_committed_event_once(engine, redis_stream):
    redis, stream = redis_stream
    store = PostgresOutboxStore(engine)
    run = PostgresRunStore(engine).create(RunInput(task="echo"))
    event = event_for_run(engine, run.id)
    dispatcher = OutboxDispatcher(store, redis, stream, lease_seconds=60)

    assert dispatcher.dispatch_once()
    messages = redis.xrange(stream)
    assert len(messages) == 1
    assert messages[0][1] == {"run_id": str(run.id), "event_id": str(event["id"])}
    assert event_for_run(engine, run.id)["published_at"] is not None
    assert not dispatcher.dispatch_once()
    assert redis.xlen(stream) == 1


def test_dispatcher_resumes_after_redis_unavailable(engine, redis_stream):
    redis, stream = redis_stream
    store = PostgresOutboxStore(engine)
    run = PostgresRunStore(engine).create(RunInput(task="echo"))

    # A bound but non-listening local socket provides a real connection failure
    # without interrupting Redis used by other modules' tests.
    with socket.socket() as unavailable:
        unavailable.bind(("127.0.0.1", 0))
        port = unavailable.getsockname()[1]
        broken = Redis(host="127.0.0.1", port=port, socket_connect_timeout=0.2,
                       socket_timeout=0.2)
        try:
            assert not OutboxDispatcher(store, broken, stream, 60).dispatch_once()
        finally:
            broken.close()

    event = event_for_run(engine, run.id)
    assert event["published_at"] is None
    assert event["claim_token"] is None
    assert redis.xlen(stream) == 0

    # A new dispatcher process (with a fresh store object) can resume delivery.
    restarted = OutboxDispatcher(PostgresOutboxStore(engine), redis, stream, 60)
    assert restarted.dispatch_once()
    assert event_for_run(engine, run.id)["published_at"] is not None
    assert redis.xrange(stream)[0][1]["event_id"] == str(event["id"])


def test_dispatcher_crash_after_publish_replays_event_without_duplicate_execution(
    engine, redis_stream, monkeypatch,
):
    redis, stream = redis_stream
    store = PostgresOutboxStore(engine)
    runs = PostgresRunStore(engine)
    run = runs.create(RunInput(task="echo"))

    class SimulatedCrash(BaseException):
        pass

    def crash_before_mark(event_id, token):
        raise SimulatedCrash

    monkeypatch.setattr(store, "mark_published", crash_before_mark)
    with pytest.raises(SimulatedCrash):
        OutboxDispatcher(store, redis, stream, 60).dispatch_once()
    event = event_for_run(engine, run.id)
    assert event["published_at"] is None
    assert event["claim_token"] is not None
    assert redis.xlen(stream) == 1

    restarted = OutboxDispatcher(PostgresOutboxStore(engine), redis, stream, 60)
    assert not restarted.dispatch_once()
    # Advance the database lease deterministically instead of sleeping.
    with engine.begin() as connection:
        connection.execute(update(outbox).where(outbox.c.id == event["id"]).values(
            claim_expires_at=func.clock_timestamp() - text("interval '1 second'")
        ))
    assert restarted.dispatch_once()
    messages = redis.xrange(stream)
    assert len(messages) == 2
    assert messages[0][1] == messages[1][1]
    assert messages[0][1]["event_id"] == str(event["id"])
    assert event_for_run(engine, run.id)["published_at"] is not None

    # The Worker uses this same atomic RunStore claim for either delivery.
    first_claim = runs.claim(run.id, 60)
    assert first_claim is not None
    assert runs.claim(run.id, 60) is None
    assert runs.finish(run.id, first_claim.token, ExecutionSuccess(result="ok"),
                       max_attempts=3, retry_delay_seconds=30)
    assert runs.claim(run.id, 60) is None
    assert runs.get(run.id).status is RunStatus.SUCCEEDED
    assert runs.get(run.id).attempt == 1
