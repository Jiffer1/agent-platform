"""Conversation transactions, owner boundaries and real Worker context snapshots."""
from unittest.mock import Mock
from uuid import UUID, uuid4

import pytest
from redis.exceptions import ConnectionError

from agent_platform.contracts import ExecutionFailure, ExecutionSuccess, RunError
from agent_platform.storage import PostgresRunStore, postgres
from agent_platform.storage.schema import outbox, runs
from test_e2e import model_service, redis_proxy, stack, start_event_stack
from test_run_api import client
from test_storage import concurrently, count, engine, finish


def create(client, title="chat"):
    response = client.post("/conversations", json={"title": title})
    assert response.status_code == 201, response.text
    return "/conversations/" + response.json()["id"]


def submit(client, chat, content):
    response = client.post(chat + "/runs", json={"content": content})
    assert response.status_code == 202, response.text
    return response.json()["id"]


def history(client, chat):
    return client.get(chat + "/messages").json()


def test_atomic_submission_pagination_and_isolation(client, engine, monkeypatch):
    cache = Mock()
    cache.get.side_effect = cache.setex.side_effect = ConnectionError()
    monkeypatch.setattr(client.app.state, "cache", cache)
    first = create(client)
    second = create(client, "another")
    assert client.get("/conversations?limit=1&offset=1").json() == [client.get(first).json()]
    with monkeypatch.context() as scoped:
        enqueue = postgres._enqueue

        def fail(*args):
            enqueue(*args)
            raise RuntimeError("injected")

        scoped.setattr(postgres, "_enqueue", fail)
        with pytest.raises(RuntimeError, match="injected"):
            submit(client, first, "rollback")
    assert client.get(first).json()["version"] == 0
    assert client.post(first + "/runs", json={"content": "x" * 40000}).status_code == 422
    assert history(client, first) == [] and count(engine, runs) == count(engine, outbox) == 0
    responses = concurrently(lambda: client.post(first + "/runs", json={"content": "hi"}))
    assert sorted(r.status_code for r in responses) == [202, 409]
    submit(client, second, "separate")
    assert count(engine, runs) == count(engine, outbox) == 2
    cache.setex.assert_not_called()
    cache.reset_mock()
    assert len(history(client, first)) == 1
    cache.get.assert_not_called()
    cache.setex.assert_not_called()
    assert client.post("/auth/register", json={"username": "other", "password": "otherpass"}).status_code == 201
    assert client.get("/conversations").json() == []
    assert client.get(first).status_code == client.get(first + "/messages").status_code == 404
    assert client.post(first + "/runs", json={"content": "no"}).status_code == 404


def test_retry_success_and_immutable_snapshot(client, engine, monkeypatch):
    cache = Mock()
    cache.get.return_value = None
    monkeypatch.setattr(client.app.state, "cache", cache)
    chat = create(client)
    store = PostgresRunStore(engine)
    failure = ExecutionFailure(kind="failure", error=RunError(code="failed", message="failed"))
    old = submit(client, chat, "unanswered")
    assert finish(store, store.claim(UUID(old), 30), failure)
    current = submit(client, chat, "retry")
    initial = client.get("/runs/" + current).json()["input"]
    assert initial["payload"]["messages"][-1]["content"] == "retry"
    assert "unanswered" not in str(initial)
    assert finish(store, store.claim(UUID(current), 30), failure)
    headers = {"Idempotency-Key": str(uuid4())}
    assert client.post(f"/runs/{old}/retry", headers=headers).status_code == 409
    path = f"/runs/{current}/retry"
    attempts = concurrently(lambda: client.post(path, headers=headers))
    assert all(r.status_code == 202 for r in attempts)
    child = attempts[0].json()["id"]
    assert attempts[1].json()["id"] == child
    assert client.get("/runs/" + child).json()["input"] == initial
    assert finish(store, store.claim(UUID(child), 30), ExecutionSuccess(result={"text": "answer"}))
    messages = history(client, chat)
    assert [m["content"] for m in messages] == ["unanswered", "retry", "answer"]
    assert messages[1]["run_id"] == messages[2]["run_id"] == child
    assert messages[1]["original_run_id"] == current
    assert client.get(chat + "/messages?offset=1&limit=1").json() == messages[1:2]
    assert client.post(path, headers={"Idempotency-Key": str(uuid4())}).status_code == 409
    submit(client, chat, "next")
    assert client.post(path, headers=headers).json()["id"] == child
    assert client.get("/runs/" + current).json()["input"] == initial


def test_context_across_redis_outage_and_restart(stack, model_service, redis_proxy):
    stack.env["AGENT_SYSTEM_PROMPT"] = "system"
    start_event_stack(stack, model_service)
    chat = create(stack.client)
    first = submit(stack.client, chat, "hello")
    stack.wait_status(first, "succeeded")
    redis_proxy.set()
    second = submit(stack.client, chat, "next")
    expected = [
        {"role": "system", "content": "system"},
        {"role": "user", "content": "hello"},
        {"role": "assistant", "content": "Hello world"},
        {"role": "user", "content": "next"},
    ]
    assert stack.get_run(second)["input"]["payload"]["messages"] == expected
    redis_proxy.clear()
    stack.wait_status(second, "succeeded")
    assert model_service[1][-1][2]["messages"] == expected
    rows = history(stack.client, chat)
    assert [r["content"] for r in rows] == ["hello", "Hello world", "next", "Hello world"]
    stack.stop_all()
    stack.start_api()
    assert history(stack.client, chat) == rows
