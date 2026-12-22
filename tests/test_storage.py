"""Integration tests run against an isolated schema on real PostgreSQL."""
import os
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, func, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.schema import CreateSchema, DropSchema

from agent_platform.contracts import (
    ExecutionFailure, ExecutionSuccess, RunConflict, RunError, RunInput,
    RunNotFound, RunStatus,
)
from agent_platform.storage import PostgresOutboxStore, PostgresRunStore
from agent_platform.storage.schema import outbox, runs
from agent_platform.storage import postgres


@pytest.fixture
def engine():
    url = os.getenv("AGENT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("set AGENT_TEST_DATABASE_URL for PostgreSQL integration tests")
    schema = f"t02_{uuid4().hex}"
    admin = create_engine(url)
    with admin.begin() as connection:
        connection.execute(CreateSchema(schema))
    database = create_engine(url, connect_args={"options": f"-c search_path={schema} -c timezone=UTC"})
    try:
        with database.begin() as connection:
            config = Config("alembic.ini")
            config.attributes["connection"] = connection
            command.upgrade(config, "head")
        yield database
    finally:
        database.dispose()
        with admin.begin() as connection:
            connection.execute(DropSchema(schema, cascade=True))
        admin.dispose()


INPUT = RunInput(task="echo", payload={"message": "hello", "nested": [1, True, None]})
ERROR = RunError(code="test_failure", message="Deterministic failure")


def finish(store, claim, outcome, max_attempts=3):
    return store.finish(claim.run.id, claim.token, outcome,
                        max_attempts=max_attempts, retry_delay_seconds=30)


def count(engine, table):
    with engine.connect() as connection:
        return connection.scalar(select(func.count()).select_from(table))


def concurrently(operation):
    barrier = Barrier(2)

    def invoke():
        barrier.wait(timeout=10)
        return operation()

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(invoke) for _ in range(2)]
        return [future.result(timeout=15) for future in futures]


def force_due(engine, table, column, row_id):
    with engine.begin() as connection:
        connection.execute(update(table).where(table.c.id == row_id).values(
            {column: func.clock_timestamp() - text("interval '1 second'")}
        ))


def test_migration_and_persistence(engine):
    store = PostgresRunStore(engine)
    record = store.create(INPUT)
    assert record.status == RunStatus.QUEUED
    assert record.attempt == 0 and record.started_at is None
    assert count(engine, runs) == count(engine, outbox) == 1
    assert store.get(uuid4()) is None
    claim = store.claim(record.id, 60)
    assert claim.run.attempt == 1
    assert finish(store, claim, ExecutionSuccess(result=INPUT.payload))
    saved = store.get(record.id)
    assert saved.status == RunStatus.SUCCEEDED
    assert saved.result == INPUT.payload and saved.error is None
    assert saved.created_at <= saved.started_at <= saved.finished_at
    engine.dispose()
    assert PostgresRunStore(engine).get(record.id) == saved
    assert store.claim(record.id, 60) is None
    assert not finish(store, claim, ExecutionFailure(kind="failure", error=ERROR))


def test_transaction_rollback(engine, monkeypatch):
    store = PostgresRunStore(engine)
    enqueue = postgres._enqueue

    def fail_after_enqueue(*args):
        enqueue(*args)
        raise RuntimeError("simulated transaction failure")

    monkeypatch.setattr(postgres, "_enqueue", fail_after_enqueue)
    with pytest.raises(RuntimeError):
        store.create(INPUT)
    assert count(engine, runs) == count(engine, outbox) == 0


def test_reschedule_transaction_rollback(engine, monkeypatch):
    store = PostgresRunStore(engine)
    record = store.create(INPUT)
    claim = store.claim(record.id, 60)
    assert finish(store, claim, ExecutionFailure(kind="safe_retry", error=ERROR))
    force_due(engine, runs, runs.c.next_attempt_at, record.id)
    enqueue = postgres._enqueue

    def fail_after_enqueue(*args):
        enqueue(*args)
        raise RuntimeError("simulated transaction failure")

    monkeypatch.setattr(postgres, "_enqueue", fail_after_enqueue)
    with pytest.raises(RuntimeError):
        store.schedule_retries(10)
    assert store.get(record.id).status == RunStatus.RETRYING
    assert count(engine, outbox) == 1
    monkeypatch.setattr(postgres, "_enqueue", enqueue)
    assert store.schedule_retries(10) == 1
    assert store.get(record.id).status == RunStatus.QUEUED
    assert count(engine, outbox) == 2


def test_database_rejects_invalid_state(engine):
    record = PostgresRunStore(engine).create(INPUT)
    with pytest.raises(IntegrityError), engine.begin() as connection:
        connection.execute(update(runs).where(runs.c.id == record.id).values(status="invalid"))
    with pytest.raises(IntegrityError), engine.begin() as connection:
        connection.execute(update(runs).where(runs.c.id == record.id).values(status="running"))
    assert PostgresRunStore(engine).get(record.id).status == RunStatus.QUEUED


def test_concurrent_claim(engine):
    store = PostgresRunStore(engine)
    record = store.create(INPUT)
    claims = concurrently(lambda: store.claim(record.id, 60))
    assert sum(claim is not None for claim in claims) == 1
    winner = next(claim for claim in claims if claim is not None)
    assert winner.run.status == RunStatus.RUNNING
    assert winner.run.attempt == 1
    assert not finish(store, winner.model_copy(update={"token": uuid4()}),
                      ExecutionSuccess(result=None))
    assert finish(store, winner, ExecutionSuccess(result=None))
    assert store.get(record.id).status == RunStatus.SUCCEEDED


def test_failure_and_idempotent_manual_retry(engine):
    store = PostgresRunStore(engine)
    record = store.create(INPUT)
    with pytest.raises(RunConflict):
        store.retry(record.id, uuid4())
    with pytest.raises(RunNotFound):
        store.retry(uuid4(), uuid4())
    claim = store.claim(record.id, 60)
    assert finish(store, claim, ExecutionFailure(kind="failure", error=ERROR))
    original = store.get(record.id)
    assert original.status == RunStatus.FAILED and original.error == ERROR
    key = uuid4()
    children = concurrently(lambda: store.retry(record.id, key))
    assert children[0] == children[1]
    child = children[0]
    assert child.status == RunStatus.QUEUED and child.input == original.input
    assert child.retry_of_run_id == original.id and child.attempt == 0
    assert store.retry(record.id, uuid4()).id != child.id
    assert store.get(record.id) == original
    assert count(engine, runs) == count(engine, outbox) == 3


def test_safe_retry_schedule_and_limit(engine):
    store = PostgresRunStore(engine)
    record = store.create(INPUT)
    claim = store.claim(record.id, 60)
    outcome = ExecutionFailure(kind="safe_retry", error=ERROR)
    assert finish(store, claim, outcome, max_attempts=2)
    waiting = store.get(record.id)
    assert waiting.status == RunStatus.RETRYING and waiting.error == ERROR
    assert waiting.finished_at is None and store.claim(record.id, 60) is None
    assert store.schedule_retries(10) == 0
    force_due(engine, runs, runs.c.next_attempt_at, record.id)
    assert sum(concurrently(lambda: store.schedule_retries(10))) == 1
    assert count(engine, outbox) == 2
    second = store.claim(record.id, 60)
    assert second.run.attempt == 2 and second.run.started_at == claim.run.started_at
    assert not finish(store, claim, outcome)
    assert finish(store, second, outcome, max_attempts=2)
    assert store.get(record.id).status == RunStatus.FAILED
    assert store.schedule_retries(10) == 0


@pytest.mark.parametrize("kind", ["blocked", "safe_retry"])
def test_waiting_can_fail(engine, kind):
    store = PostgresRunStore(engine)
    record = store.create(INPUT)
    with pytest.raises(RunConflict):
        store.fail_waiting(record.id, ERROR)
    assert finish(store, store.claim(record.id, 60), ExecutionFailure(kind=kind, error=ERROR))
    failed = store.fail_waiting(record.id, ERROR)
    assert failed.status == RunStatus.FAILED and failed.finished_at is not None
    with pytest.raises(RunConflict):
        store.resume(record.id)
    with pytest.raises(RunConflict):
        store.fail_waiting(record.id, ERROR)


def test_blocked_resume(engine):
    store = PostgresRunStore(engine)
    record = store.create(INPUT)
    with pytest.raises(RunConflict):
        store.resume(record.id)
    with pytest.raises(RunNotFound):
        store.resume(uuid4())
    assert finish(store, store.claim(record.id, 60), ExecutionFailure(kind="blocked", error=ERROR))
    blocked = store.get(record.id)
    assert blocked.status == RunStatus.BLOCKED and blocked.error == ERROR
    assert store.claim(record.id, 60) is None
    resumed = store.resume(record.id)
    assert resumed.status == RunStatus.QUEUED and resumed.error is None
    assert count(engine, outbox) == 2
    with pytest.raises(RunConflict):
        store.resume(record.id)
    assert finish(store, store.claim(record.id, 60), ExecutionSuccess(result="resumed"))


def test_expired_claim_and_renewal(engine):
    store = PostgresRunStore(engine)
    record = store.create(INPUT)
    claim = store.claim(record.id, 60)
    assert not store.renew(record.id, uuid4(), 90)
    assert store.renew(record.id, claim.token, 90)
    assert store.expire_claims(10) == 0
    force_due(engine, runs, runs.c.claim_expires_at, record.id)
    assert not store.renew(record.id, claim.token, 60)
    assert not finish(store, claim, ExecutionSuccess(result="too late"))
    assert sum(concurrently(lambda: store.expire_claims(10))) == 1
    failed = store.get(record.id)
    assert failed.status == RunStatus.FAILED
    assert failed.error.code == "execution_uncertain"
    assert not finish(store, claim, ExecutionSuccess(result="too late"))


def test_outbox_claim_release_expiry_and_publish(engine):
    run_store = PostgresRunStore(engine)
    store = PostgresOutboxStore(engine)
    record = run_store.create(INPUT)
    batches = concurrently(lambda: store.claim_pending(1, 60))
    assert sum(map(len, batches)) == 1
    first = next(batch[0] for batch in batches if batch)
    assert first.event.run_id == record.id
    assert not store.mark_published(first.event.id, uuid4())
    assert not store.release(first.event.id, uuid4())
    assert store.release(first.event.id, first.token)
    second = store.claim_pending(1, 60)[0]
    assert second.event == first.event and second.token != first.token
    assert not store.mark_published(first.event.id, first.token)
    force_due(engine, outbox, outbox.c.claim_expires_at, first.event.id)
    assert not store.mark_published(second.event.id, second.token)
    assert not store.release(second.event.id, second.token)
    third = store.claim_pending(1, 60)[0]
    assert third.event == first.event
    assert store.mark_published(third.event.id, third.token)
    assert store.claim_pending(10, 60) == []
    assert not store.release(third.event.id, third.token)
