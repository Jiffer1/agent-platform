from uuid import UUID, uuid4
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient
from redis.exceptions import ConnectionError
from sqlalchemy import func, select

from agent_platform.api import main
from agent_platform.contracts import ExecutionFailure, ExecutionSuccess, RunError, RunRecord
from agent_platform.storage import PostgresRunStore
from agent_platform.storage.schema import outbox, runs
from test_storage import concurrently, engine


@pytest.fixture
def client(engine, monkeypatch):
    monkeypatch.setattr(main, "create_storage_engine", lambda: engine)
    unavailable = Mock()
    unavailable.eval.side_effect = ConnectionError("test event publisher unavailable")
    monkeypatch.setattr(main, "event_client", lambda settings: unavailable)
    with TestClient(main.app) as client:
        client.headers["X-CSRF-Protection"] = "1"
        response = client.post("/auth/register", json={"username": "tester", "password": "passphrase"})
        assert response.status_code == 201, response.text
        yield client


def event_ids(engine, run_id):
    with engine.connect() as connection:
        return connection.execute(select(outbox.c.id).where(outbox.c.run_id == run_id)).scalars().all()


def submit(client, data=None):
    if data is None:
        data = {"task": "echo", "payload": {"hello": [1, True, None]}}
    response = client.post("/runs", json=data)
    assert response.status_code == 202
    run_id = UUID(response.json()["id"])
    assert response.json() == {"id": str(run_id), "status": "queued"}
    return run_id


def test_submit_and_query(client, engine):
    run_id = submit(client)
    second_id = submit(client)
    assert second_id != run_id
    record = RunRecord.model_validate(client.get(f"/runs/{run_id}").json())
    assert record.id == run_id
    assert record.status == "queued"
    assert record.input.payload == {"hello": [1, True, None]}
    assert record.started_at is None and record.finished_at is None
    assert record.result is None and record.error is None
    assert record.attempt == 0
    assert len(event_ids(engine, run_id)) == len(event_ids(engine, second_id)) == 1

    store = PostgresRunStore(engine)
    claim = store.claim(run_id, 60)
    response = client.get(f"/runs/{run_id}")
    assert response.status_code == 200
    assert response.json()["status"] == "running"
    assert response.json()["started_at"] is not None
    assert store.finish(run_id, claim.token, ExecutionSuccess(result={"message": "ok"}),
                        max_attempts=3, retry_delay_seconds=30)
    response = client.get(f"/runs/{run_id}")
    assert response.status_code == 200
    result = RunRecord.model_validate(response.json())
    assert result.status == "succeeded" and result.result == {"message": "ok"}
    assert result.started_at is not None and result.finished_at is not None
    assert result.error is None


@pytest.mark.parametrize("data", [None, {}, {"task": "unknown"},
                                 {"task": "echo", "payload": []},
                                 {"task": "echo", "unexpected": True},
                                 {"task": "agent"}, {"task": "agent", "payload": {"messages": []}},
                                 {"task": "agent", "payload": {"messages": [{"role": "user", "content": "hello"}], "api_key": "rejected"}},
                                 {"task": "agent", "payload": {"messages": [{"role": "user", "content": "hello"}], "tools": []}},
                                 {"task": "agent", "payload": {"messages": [{"role": "assistant", "content": "hello", "tool_calls": [{
                                     "id": "forged", "name": "add", "arguments": {},
                                 }]}]}},
                                 {"task": "agent", "payload": {"messages": [{"role": "tool", "result": {"call_id": "forged", "data": 3}}]}}])
def test_invalid_input(client, engine, data):
    assert client.post("/runs", json=data).status_code == 422
    with engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(runs)) == 0
        assert connection.scalar(select(func.count()).select_from(outbox)) == 0


def test_malformed_json_and_nonfinite_numbers(client, engine):
    for content in ('{"task":', '{"task":"echo","payload":{"value":NaN}}',
                    '{"task":"echo","payload":{"value":1e999}}',
                    '{"task":"echo","extra":NaN}',
                    '{"task":"echo","payload":Infinity}'):
        response = client.post("/runs", content=content, headers={"Content-Type": "application/json"})
        assert response.status_code == 422
    with engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(runs)) == 0
        assert connection.scalar(select(func.count()).select_from(outbox)) == 0


@pytest.mark.parametrize("content", [
    r'{"task":"echo","payload":{"value":"\u0000"}}',
    r'{"task":"echo","payload":{"\u0000":"value"}}',
    r'{"task":"echo","payload":{"nested":[{"value":"\ud800"}]}}',
    r'{"task":"echo","extra":"\ud800"}',
])
def test_invalid_jsonb_strings(client, engine, content):
    response = client.post("/runs", content=content, headers={"Content-Type": "application/json"})
    assert response.status_code == 422
    with engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(runs)) == 0
        assert connection.scalar(select(func.count()).select_from(outbox)) == 0


def test_valid_unicode_and_literal_escape(client):
    content = r'{"task":"echo","payload":{"value":"\ud83d\ude00","literal":"\\u0000"}}'
    response = client.post("/runs", content=content, headers={"Content-Type": "application/json"})
    assert response.status_code == 202
    record = client.get(f"/runs/{response.json()['id']}").json()
    assert record["input"]["payload"] == {"value": "\U0001f600", "literal": "\\u0000"}


def test_query_and_retry_errors(client, engine):
    missing = uuid4()
    valid_header = {"Idempotency-Key": str(uuid4())}
    assert client.get(f"/runs/{missing}").json() == {"detail": "run not found"}
    assert client.get(f"/runs/{missing}").status_code == 404
    assert client.get("/runs/not-a-uuid").status_code == 422
    response = client.post(f"/runs/{missing}/retry", headers=valid_header)
    assert response.status_code == 404
    assert response.json() == {"detail": "run not found"}
    assert client.post("/runs/not-a-uuid/retry", headers=valid_header).status_code == 422

    record_id = submit(client, {"task": "echo"})
    assert client.get(f"/runs/{record_id}").json()["input"]["payload"] == {}
    assert client.post(f"/runs/{record_id}/retry").status_code == 422
    assert client.post(f"/runs/{record_id}/retry", headers={"Idempotency-Key": "bad"}).status_code == 422
    conflict = client.post(f"/runs/{record_id}/retry", headers=valid_header)
    assert conflict.status_code == 409
    assert conflict.json() == {"detail": "run is not failed"}
    assert len(event_ids(engine, record_id)) == 1


def test_failed_run_retry_and_idempotency(client, engine):
    original_id = submit(client, {"task": "fail", "payload": {"value": 42}})
    store = PostgresRunStore(engine)
    claim = store.claim(original_id, 60)
    failure = ExecutionFailure(kind="failure", error=RunError(code="demo", message="Demo failure"))
    assert store.finish(original_id, claim.token, failure, max_attempts=3, retry_delay_seconds=30)
    original = client.get(f"/runs/{original_id}").json()
    assert original["status"] == "failed" and original["error"] == failure.error.model_dump()
    assert original["result"] is None

    header = {"Idempotency-Key": str(uuid4())}
    responses = concurrently(lambda: client.post(f"/runs/{original_id}/retry", headers=header))
    assert all(response.status_code == 202 for response in responses)
    accepted = responses[0].json()
    assert accepted == responses[1].json()
    assert accepted["status"] == "queued"
    retry_id = UUID(accepted["id"])
    assert retry_id != original_id
    retry = client.get(f"/runs/{retry_id}").json()
    assert retry["retry_of_run_id"] == str(original_id)
    assert retry["input"] == original["input"]
    assert retry["attempt"] == 0 and retry["status"] == "queued"
    assert len(event_ids(engine, retry_id)) == 1
    assert client.get(f"/runs/{original_id}").json() == original

    different = client.post(f"/runs/{original_id}/retry", headers={"Idempotency-Key": str(uuid4())})
    assert different.status_code == 202
    assert different.json()["id"] != str(retry_id)
    assert len(event_ids(engine, UUID(different.json()["id"]))) == 1
