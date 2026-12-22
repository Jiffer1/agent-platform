import os
from time import monotonic, sleep
import pytest
from redis import Redis

from agent_platform.config import Settings
from agent_platform.contracts import ExecutionFailure, ExecutionSuccess, RunError, RunInput, RunStatus
from agent_platform.events import RunEvent, RunEventPublisher, stream_key
from agent_platform.storage import PostgresRunStore
from test_storage import engine, force_due
from agent_platform.storage.schema import runs


@pytest.fixture
def event_redis():
    url = os.getenv("AGENT_TEST_REDIS_URL")
    if not url:
        pytest.skip("set AGENT_TEST_REDIS_URL for run event tests")
    redis = Redis.from_url(url, decode_responses=True)
    keys = []
    try:
        yield redis, keys
    finally:
        if keys:
            redis.delete(*keys)
        redis.close()


def read(redis, key):
    return [RunEvent.model_validate_json(fields["event"]) for _, fields in redis.xrange(key)]


def test_committed_status_and_stale_attempt_fence(engine, event_redis):
    redis, keys = event_redis
    publisher = RunEventPublisher(redis, Settings(event_retention_seconds=60))
    store = PostgresRunStore(engine, publisher.status)
    record = store.create(RunInput(task="echo"))
    key = stream_key(record.id)
    keys.append(key)
    claim = store.claim(record.id, 60)
    publisher.status(claim.run)
    sink = publisher.scope(claim, store)
    sink("model.text_delta", {"text": "hello"})
    assert store.finish(record.id, claim.token, ExecutionSuccess(result={"text": "hello"}),
                        max_attempts=3, retry_delay_seconds=1)
    sink("model.text_delta", {"text": "stale"})
    # Even an already captured older running record cannot follow the terminal event.
    publisher.status(claim.run)
    assert [event.type for event in read(redis, key)] == [
        "run.status_changed", "run.status_changed", "model.text_delta", "run.completed",
    ]
    assert read(redis, key)[-1].data == {"status": "succeeded"}
    assert 0 < redis.ttl(key) <= 60
    assert not store.is_claim_active(record.id, claim.token)


def test_trim_and_retention_repair(engine, event_redis):
    redis, keys = event_redis
    publisher = RunEventPublisher(redis, Settings(event_max_length=2, event_retention_seconds=60))
    # Omit store callback to simulate a lost terminal event and expiry write.
    store = PostgresRunStore(engine)
    record = store.create(RunInput(task="echo"))
    key = stream_key(record.id)
    keys.append(key)
    claim = store.claim(record.id, 60)
    sink = publisher.scope(claim, store)
    for text in ("a", "b", "c"):
        sink("model.text_delta", {"text": text})
    assert [event.data["text"] for event in read(redis, key)] == ["b", "c"]
    assert redis.ttl(key) == -1
    publisher.reconcile_retention(store)
    assert redis.ttl(key) == -1  # Active Run is not expired.
    assert store.finish(record.id, claim.token, ExecutionSuccess(result={"text": "abc"}),
                        max_attempts=3, retry_delay_seconds=1)
    for _ in range(100):
        publisher.reconcile_retention(store)
        if redis.ttl(key) >= 0:
            break
    assert 0 < redis.ttl(key) <= 60
    assert read(redis, key)[-1].type == "model.text_delta"
    store_record = store.get(record.id)
    assert store_record.status == RunStatus.SUCCEEDED and store_record.result == {"text": "abc"}


def test_retry_and_expired_claim_events_cannot_be_overwritten(engine, event_redis):
    redis, keys = event_redis
    publisher = RunEventPublisher(redis, Settings())
    store = PostgresRunStore(engine, publisher.status)
    record = store.create(RunInput(task="agent", payload={"messages": [{"role": "user", "content": "hello"}]}))
    key = stream_key(record.id)
    keys.append(key)
    first = store.claim(record.id, 60)
    publisher.status(first.run)
    assert store.finish(record.id, first.token, ExecutionFailure(
        kind="safe_retry", error=RunError(code="rate_limited", message="Rate limited")),
        max_attempts=3, retry_delay_seconds=1)
    force_due(engine, runs, runs.c.next_attempt_at, record.id)
    assert store.schedule_retries(1) == 1
    second = store.claim(record.id, 60)
    publisher.status(second.run)
    publisher.scope(first, store)("model.text_delta", {"text": "stale"})
    publisher.status(first.run)
    publisher.scope(second, store)("model.text_delta", {"text": "second"})
    force_due(engine, runs, runs.c.claim_expires_at, record.id)
    assert store.expire_claims(1) == 1
    publisher.scope(second, store)("model.text_delta", {"text": "late"})
    events = read(redis, key)
    assert [(event.attempt, event.data.get("status")) for event in events if event.type.startswith("run.")] == [
        (0, "queued"), (1, "running"), (1, "retrying"), (1, "queued"), (2, "running"), (2, "failed"),
    ]
    assert [event.data["text"] for event in events if event.type == "model.text_delta"] == ["second"]
    assert store.get(record.id).error.code == "execution_uncertain"


def test_terminal_history_expires_but_durable_result_remains(engine, event_redis):
    redis, keys = event_redis
    publisher = RunEventPublisher(redis, Settings(event_retention_seconds=1))
    store = PostgresRunStore(engine, publisher.status)
    record = store.create(RunInput(task="echo"))
    key = stream_key(record.id)
    keys.append(key)
    claim = store.claim(record.id, 60)
    publisher.status(claim.run)
    assert store.finish(record.id, claim.token, ExecutionSuccess(result={"message": "kept"}),
                        max_attempts=3, retry_delay_seconds=1)
    assert redis.pttl(key) > 0
    deadline = monotonic() + 4
    while redis.exists(key) and monotonic() < deadline:
        sleep(0.05)
    assert not redis.exists(key)
    assert store.get(record.id).result == {"message": "kept"}
