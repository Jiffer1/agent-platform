"""Atomic admission, step-scoped accounting and continuation of blocked work."""
from uuid import UUID

import pytest
from sqlalchemy import text

from agent_platform.agent import AgentRuntime
from agent_platform.models import ModelCompleted, ModelError, ModelRequest, ModelUsage, TextDelta
from agent_platform.storage import PostgresRunStore
from agent_platform.storage.checkpoint import prepare
from agent_platform.storage.schema import runs
from agent_platform.storage.trace import Journal
from test_conversations import create, history, submit
from test_e2e import model_service, stack, start_event_stack
from test_run_api import client, event_ids
from test_storage import concurrently, engine, force_due
from test_tool_loop import Script


def configure(client, engine, tokens=10000, period="daily", max_active=4):
    uid = client.get("/auth/me").json()["id"]
    path = f"/admin/users/{uid}/quota"
    policy = {"tokens": tokens, "period": period, "max_active": max_active}
    with engine.begin() as conn:
        conn.execute(text("UPDATE users SET role='admin' WHERE id=:uid"), {"uid": uid})
    try:
        response = client.put(path, json=policy)
        assert response.status_code == 200, response.text
    finally:
        with engine.begin() as conn:
            conn.execute(text("UPDATE users SET role='user' WHERE id=:uid"), {"uid": uid})
    current = client.get("/quota").json()
    assert all(current[k] == v for k, v in policy.items())


def test_active_limits_and_permissions(client, engine, monkeypatch):
    uid = client.get("/auth/me").json()["id"]
    path = f"/admin/users/{uid}/quota"
    policy = {"tokens": 10000, "period": "monthly", "max_active": 1}
    assert client.put(path, json=policy).status_code == 403
    configure(client, engine, **policy)
    responses = concurrently(lambda: client.post("/runs", json={"task": "echo"}))
    assert sorted(r.status_code for r in responses) == [202, 429]
    assert client.get("/quota").json()["active"] == 1
    monkeypatch.setenv("AGENT_QUOTA_GLOBAL_ACTIVE", "1")
    assert client.post("/auth/register", json={
        "username": "second", "password": "test-password"
    }).status_code == 201
    assert client.post("/runs", json={"task": "echo"}).status_code == 429


def execution(client, engine):
    rid = UUID(submit(client, create(client), "hello"))
    claim = PostgresRunStore(engine).claim(rid, 60)
    request = ModelRequest.model_validate(claim.run.input.payload)
    journal = Journal(engine, claim)
    prepare(journal, AgentRuntime(Script()), [])
    return journal, request


def test_estimated_usage_and_correction(client, engine):
    configure(client, engine, period="fixed")
    journal, request = execution(client, engine)
    provider = Script([TextDelta(text="done"), ModelCompleted(reason="stop")])
    result = AgentRuntime(provider).run(request, journal=journal)
    assert result.result["usage"] is None
    quota = client.get("/quota").json()
    assert quota["reserved"] == 0 and quota["used"] == quota["estimated"] > 0
    row, = client.get("/quota/ledger").json()
    assert row["source"] == "estimated" and row["basis"] and row["price_version"]
    assert row["cost"] is not None
    path = f"/admin/usage/{row['step_id']}"
    correction = {"input_tokens": 10, "output_tokens": 20}
    assert client.put(path, json=correction).status_code == 403
    with engine.begin() as conn:
        conn.execute(text("UPDATE users SET role='admin'"))
    for _ in range(2):
        assert client.put(path, json=correction).status_code == 200
        assert client.get("/quota").json()["used"] == 30
    client.post("/auth/register", json={"username": "other", "password": "test-password"})
    assert client.get("/quota/ledger").json() == []


def test_reservation_crosses_period(client, engine):
    configure(client, engine)
    journal, request = execution(client, engine)
    step = journal.start(1, request, "test", "Script")
    assert client.get("/quota").json()["reserved"] > 0
    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE usage_ledger SET period_start=period_start-interval '1 day',
                period_end=period_end-interval '1 day',reserved_at=reserved_at-interval '1 day'
            WHERE step_id=:id
        """), {"id": step})
    result = {"reason": "stop", "text": "ok", "usage": {
        "input_tokens": 4, "output_tokens": 5, "total_tokens": 9}}
    journal.finish(step, result)
    journal.finish(step, result)
    with engine.connect() as conn:
        assert conn.execute(text("""
            SELECT source,input_tokens,output_tokens FROM usage_ledger
        """)).one() == ("actual", 4, 5)
    quota = client.get("/quota").json()
    assert quota["used"] == quota["reserved"] == 0


def test_unknown_consumption_settled_on_expiry(client, engine):
    configure(client, engine)
    journal, request = execution(client, engine)
    journal.start(1, request, "test", "Script")
    held = client.get("/quota").json()["reserved"]
    force_due(engine, runs, runs.c.claim_expires_at, journal.run_id)
    assert PostgresRunStore(engine).expire_claims(1) == 1
    quota = client.get("/quota").json()
    assert quota["reserved"] == 0 and quota["estimated"] == held > 0


def test_actual_overage_prevents_next_request(client, engine):
    configure(client, engine, tokens=3000)
    journal, request = execution(client, engine)
    usage = ModelUsage(input_tokens=2500, output_tokens=600, total_tokens=3100)
    provider = Script([TextDelta(text="done"), ModelCompleted(reason="stop", usage=usage)])
    assert AgentRuntime(provider).run(request, journal=journal).kind == "success"
    assert client.get("/quota").json()["used"] == 3100
    other, request = execution(client, engine)
    outcome = AgentRuntime(provider).run(request, journal=other)
    assert outcome.kind == "blocked" and len(provider.requests) == 1


def test_blocked_continuation_no_tool_replay(stack, model_service):
    stack.env["AGENT_RUNTIME_RETRY_DELAY_SECONDS"] = "0"
    start_event_stack(stack, model_service)
    configure(stack.client, stack.engine, tokens=2650)
    chat = create(stack.client)
    rid = submit(stack.client, chat, "calculate")
    blocked = stack.wait_status(rid, "blocked")
    assert blocked["error"]["code"] == "quota_exhausted"
    assert len(model_service[1]) == 1
    path = f"/runs/{rid}/steps"
    initial = stack.client.get(path).json()
    assert [s["kind"] for s in initial] == ["model", "tool", "tool"]
    assert len(event_ids(stack.engine, UUID(rid))) == 1
    configure(stack.client, stack.engine)
    final = stack.wait_status(rid, "succeeded")
    assert final["attempt"] == 2 and len(model_service[1]) == 3
    assert stack.client.get(path).json()[:3] == initial
    assert stack.client.get("/quota").json()["actual"] == 11
    assert len(event_ids(stack.engine, UUID(rid))) == 2
    assert [m["content"] for m in history(stack.client, chat)] == ["calculate", "Hello world"]


@pytest.mark.parametrize("limit", ["user", "global"])
def test_atomic_reservations(client, engine, monkeypatch, limit):
    configure(client, engine, tokens=3000 if limit == "user" else 10000)
    if limit == "global":
        monkeypatch.setenv("AGENT_QUOTA_GLOBAL_TOKENS", "3000")
    pending = iter([execution(client, engine), execution(client, engine)])

    def reserve():
        journal, request = next(pending)
        try:
            journal.start(1, request, "test", "Script")
            return "reserved"
        except ModelError as error:
            return error.code

    assert sorted(concurrently(reserve)) == ["quota_exhausted", "reserved"]
    assert 0 < client.get("/quota").json()["reserved"] < 3000


@pytest.mark.parametrize("timeout", [False, True])
def test_block_wait_preserves_budget_and_obeys_timeout(client, engine, monkeypatch, timeout):
    configure(client, engine, tokens=1)
    journal, request = execution(client, engine)
    with pytest.raises(ModelError):
        journal.start(1, request, "test", "Script")
    rid = journal.run_id
    store = PostgresRunStore(engine)
    assert store.get(rid).status == "blocked"
    assert store.schedule_retries(10) == 0
    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE checkpoints SET blocked_at=blocked_at-interval '1 hour',
                deadline=deadline-interval '1 hour'
        """))
    if timeout:
        # Both intervals fit alone. Together they exceed the cumulative limit.
        with engine.begin() as conn:
            conn.execute(text("""
                UPDATE checkpoints SET waited=interval '3 minutes',
                    blocked_at=clock_timestamp()-interval '3 minutes'
            """))
        monkeypatch.setenv("AGENT_QUOTA_MAX_BLOCK_SECONDS", "300")
    else:
        configure(client, engine)
    assert sum(concurrently(lambda: store.schedule_retries(10))) == 1
    record = store.get(rid)
    if timeout:
        assert record.status == "failed" and record.error.code == "quota_wait_timeout"
        assert client.get("/quota").json()["active"] == 0
    else:
        assert record.status == "queued" and len(event_ids(engine, rid)) == 2
        with engine.connect() as conn:
            assert conn.scalar(text("""
                SELECT deadline>clock_timestamp() AND waited>=interval '1 hour' FROM checkpoints
            """))
