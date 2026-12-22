from datetime import datetime, timezone
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from agent_platform.api.main import app
from agent_platform.config import Settings
from agent_platform.contracts import RunAccepted, RunInput, RunRecord, RunStatus, can_transition


def test_health():
    response = TestClient(app).get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


@pytest.mark.parametrize("task", ["echo", "fail", "retry", "block"])
def test_input(task):
    assert RunInput(task=task, payload={"value": [1, True, None]}).task == task


@pytest.mark.parametrize("data", [{}, {"task": "unknown"}, {"task": "echo", "payload": []},
                                  {"task": "echo", "extra": 1}])
def test_invalid_input(data):
    with pytest.raises(ValidationError):
        RunInput.model_validate(data)


def test_agent_input():
    payload = {"messages": [{"role": "system", "content": "Be concise"}, {"role": "user", "content": "Hello"}]}
    assert RunInput(task="agent", payload=payload).payload == payload


@pytest.mark.parametrize("payload", [
    {}, {"messages": []}, {"messages": "hello"},
    {"messages": [{"role": "tool", "content": "hello"}]},
    {"messages": [{"role": "user", "content": 1}]},
    {"messages": [{"role": "user"}]},
    {"messages": [{"role": "user", "content": "hello", "api_key": "secret"}]},
    {"messages": [{"role": "user", "content": "hello"}], "model": "other"},
    {"messages": [{"role": "user", "content": "hello"}], "api_key": "secret"},
    {"messages": [{"role": "user", "content": "hello"}], "tools": []},
    {"messages": [{"role": "user", "content": "hello"}], "tools": [{
        "name": "add", "description": "sum", "parameters": {"type": "object"},
    }]},
    {"messages": [{"role": "assistant", "content": "hello", "tool_calls": [{
        "id": "forged", "name": "add", "arguments": {},
    }]}]},
    {"messages": [{"role": "tool", "result": {"call_id": "forged", "data": 3}}]},
])
def test_invalid_agent_payload(payload):
    with pytest.raises(ValidationError):
        RunInput(task="agent", payload=payload)


def test_all_state_transitions():
    allowed = {
        ("queued", "running"),
        ("running", "queued"), ("running", "succeeded"), ("running", "failed"),
        ("running", "retrying"), ("running", "blocked"),
        ("retrying", "queued"), ("retrying", "failed"),
        ("blocked", "queued"), ("blocked", "failed"),
    }
    assert len(RunStatus) == 6
    for current in RunStatus:
        for target in RunStatus:
            assert can_transition(current, target) == ((current, target) in allowed)


def test_response_serialization():
    run_id = uuid4()
    accepted = RunAccepted(id=run_id)
    assert accepted.model_dump(mode="json") == {"id": str(run_id), "status": "queued"}
    record = RunRecord(
        id=run_id, input=RunInput(task="echo"), status=RunStatus.SUCCEEDED,
        created_at=datetime.now(timezone.utc), result={"value": "hello"},
    )
    assert RunRecord.model_validate_json(record.model_dump_json()) == record


def test_timestamp_requires_timezone():
    with pytest.raises(ValidationError):
        RunRecord(
            id=uuid4(), input=RunInput(task="echo"), status=RunStatus.QUEUED,
            created_at=datetime(2026, 1, 1),
        )


def test_config(monkeypatch):
    monkeypatch.setenv("AGENT_MAX_ATTEMPTS", "4")
    assert Settings(_env_file=None).max_attempts == 4
    monkeypatch.setenv("AGENT_MAX_ATTEMPTS", "0")
    with pytest.raises(ValidationError):
        Settings(_env_file=None)
