"""Trace ownership, durable call boundaries and request reconstruction."""
from uuid import uuid4

import pytest
from sqlalchemy.exc import SQLAlchemyError

from agent_platform.agent import AgentRuntime
from agent_platform.context import ContextManager, ContextSettings
from agent_platform.models import ModelCompleted, ModelRequest, TextDelta
from agent_platform.storage import PostgresRunStore
from agent_platform.storage.trace import Journal
from test_e2e import model_service, redis_proxy, stack, start_event_stack, submit_prompt
from test_run_api import client, submit
from test_storage import engine
from test_tool_loop import Script


def test_trace_tool_results_and_actual_retries(stack, model_service, redis_proxy):
    stack.env["AGENT_RUNTIME_RETRY_DELAY_SECONDS"] = "0"
    start_event_stack(stack, model_service)
    rid = submit_prompt(stack, "calculate")
    stack.wait_status(rid, "succeeded")
    redis_proxy.set()
    path = f"/runs/{rid}/steps"
    response = stack.client.get(path)
    assert response.status_code == 200
    assert "local-test-key" not in response.text and "private upstream error" not in response.text
    rows = response.json()
    assert len({r["id"] for r in rows}) == len(rows) == 5
    assert [r["seq"] for r in rows] == sorted({r["seq"] for r in rows})
    assert all(r["attempt"] == 1 for r in rows)
    assert stack.client.get(path + "?offset=1&limit=2").json() == rows[1:3]
    assert stack.client.get(path + "?limit=0").status_code == 422
    assert [r["kind"] for r in rows] == ["model", "tool", "tool", "model", "model"]
    assert [r["round"] for r in rows] == [1, 1, 1, 2, 2]
    assert [r["status"] for r in rows] == ["succeeded"] * 3 + ["failed", "succeeded"]
    assert {r["call_id"]: r["result"]["data"] for r in rows[1:3]} == {"call-0": 3, "call-1": 4}
    assert rows[3]["error"] and rows[3]["request"] == rows[4]["request"]
    request = ModelRequest.model_validate(rows[4]["request"])
    assert request.tools[0].name == "add"
    assert [message.result.data for message in request.messages[-2:]] == [3, 4]
    assert rows[4]["result"]["text"] == "Hello world"
    assert rows[4]["result"]["usage"]["total_tokens"] == 5
    assert len(model_service[1]) == 3
    assert stack.client.get(f"/runs/{uuid4()}/steps").status_code == 404
    assert stack.client.post("/auth/register", json={
        "username": "observer", "password": "unused-password"
    }).status_code == 201
    assert stack.client.get(path).status_code == 404
    stack.client.cookies.clear()
    assert stack.client.get(path).status_code == 401


@pytest.fixture
def execution(client, engine):
    request = ModelRequest(messages=[
        {"role": "system", "content": "brief"},
        {"role": "user", "content": "old"},
        {"role": "assistant", "content": "reply"},
        {"role": "user", "content": "current"},
    ])
    rid = submit(client, {"task": "agent", "payload": request.model_dump(mode="json")})
    claim = PostgresRunStore(engine).claim(rid, 60)
    journal = Journal(engine, claim)
    provider = Script([TextDelta(text="result"), ModelCompleted(reason="stop")])
    context = ContextManager(ContextSettings(max_tokens=12, output_tokens=10),
                             counter=lambda r: len(r.messages))
    runtime = AgentRuntime(provider, context=context)
    return runtime, request, journal, f"/runs/{rid}/steps"


def test_lost_commit_ack_retries_same_step(execution, client, monkeypatch):
    runtime, request, journal, path = execution
    original = journal._finish
    writes = []

    def lose_ack(*args, **kwargs):
        writes.append(1)
        result = original(*args, **kwargs)
        if len(writes) == 1:
            raise SQLAlchemyError("commit acknowledgement lost")
        return result

    monkeypatch.setattr(journal, "_finish", lose_ack)
    outcome = runtime.run(request, journal=journal)
    assert outcome.result["text"] == "result"
    assert len(writes) == 2 and len(runtime.provider.requests) == 1
    step, = client.get(path).json()
    assert step["status"] == "succeeded"
    actual = ModelRequest.model_validate(step["request"])
    assert actual == runtime.provider.requests[0]
    assert actual.messages == [request.messages[0], request.messages[-1]]


@pytest.mark.parametrize("boundary", ["start", "_finish"])
def test_trace_outage_stops_execution(execution, client, monkeypatch, boundary):
    runtime, request, journal, path = execution

    def unavailable(*args, **kwargs):
        raise SQLAlchemyError("private diagnostic")

    monkeypatch.setattr(journal, boundary, unavailable)
    try:
        outcome = runtime.run(request, journal=journal)
    except SQLAlchemyError:
        # Worker converts unclassified execution failures to execution_uncertain.
        pass
    else:
        assert outcome.kind == "failure"
        assert "private diagnostic" not in outcome.error.message
    steps = client.get(path).json()
    if boundary == "start":
        assert not runtime.provider.requests and not steps
    else:
        assert len(runtime.provider.requests) == len(steps) == 1
        assert steps[0]["status"] == "running" and steps[0]["result"] is None
