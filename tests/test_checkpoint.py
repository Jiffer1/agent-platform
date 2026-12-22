"""Inject worker loss before and after durable model/tool boundaries."""
from uuid import UUID

import pytest
from sqlalchemy import text

from agent_platform.agent import AgentRuntime, RuntimeSettings
from agent_platform.models import ModelCompleted, ModelRequest, ModelUsage, TextDelta
from agent_platform.storage import PostgresRunStore
from agent_platform.storage.schema import runs
from agent_platform.storage.trace import Journal
from agent_platform.tools import ToolCall, ToolDefinition, ToolExecutor, ToolRegistry
from test_conversations import create, history, submit
from test_e2e import model_service, redis_proxy, sse_frames, stack
from test_run_api import client, event_ids
from test_storage import concurrently, engine, finish, force_due
from test_tool_loop import Script


class WorkerLost(BaseException):
    """Bypass application error handling just as a process exit would."""


@pytest.fixture
def job(client, engine):
    chat = create(client)
    rid = UUID(submit(client, chat, "double"))
    store = PostgresRunStore(engine)
    claim = store.claim(rid, 60)
    request = ModelRequest.model_validate(claim.run.input.payload)
    return store, claim, request, chat


def expire(store, claim):
    force_due(store.engine, runs, runs.c.claim_expires_at, claim.run.id)
    assert sum(concurrently(lambda: store.expire_claims(10))) == 1
    return store.get(claim.run.id)


def deadline(engine, rid):
    with engine.connect() as conn:
        return conn.scalar(text("SELECT deadline FROM checkpoints WHERE run_id=:id"), {"id": rid})


def scripted_worker():
    invoked = []
    registry = ToolRegistry()

    def double(n):
        invoked.append(n)
        return n * 2

    registry.register(ToolDefinition(name="double", description="double", parameters={"type": "object"}),
                      double)
    usage = ModelUsage(input_tokens=2, output_tokens=1, total_tokens=3)
    provider = Script(
        [ModelCompleted(reason="tool_calls", usage=usage, tool_calls=[
            ToolCall(id=str(i), name="double", arguments={"n": i}) for i in (1, 2)
        ])],
        [TextDelta(text="2,4"), ModelCompleted(reason="stop", usage=usage)],
    )
    limits = RuntimeSettings(max_rounds=2, max_tool_calls=2)
    return AgentRuntime(provider, ToolExecutor(registry), limits), invoked


@pytest.mark.parametrize("boundary", [1, 2, 4], ids=["model", "partial_batch", "before_terminal"])
def test_resume_without_replaying_steps(job, engine, client, monkeypatch, boundary):
    store, claim, request, chat = job
    rid = claim.run.id
    runtime, invoked = scripted_worker()
    journal = Journal(engine, claim)
    original = journal.finish
    saved = []

    def interrupt(*args, **kwargs):
        original(*args, **kwargs)
        saved.append(args[0])
        if len(saved) == boundary:
            raise WorkerLost

    monkeypatch.setattr(journal, "finish", interrupt)
    with pytest.raises(WorkerLost):
        runtime.run(request, journal=journal)
    before = deadline(engine, rid)
    assert before is not None
    assert expire(store, claim).status == "queued"
    assert len(event_ids(engine, rid)) == 2
    resumed = store.claim(rid, 60)
    assert resumed.run.attempt == 2 and resumed.token != claim.token
    assert client.get(f"/runs/{rid}").json()["recovery_count"] == 1
    with pytest.raises(RuntimeError, match="stale"):
        original(saved[-1], {"text": "late"})
    worker = AgentRuntime(runtime.provider, runtime.tools, runtime.limits)
    outcome = worker.run(request, journal=Journal(engine, resumed))
    assert outcome.result["text"] == "2,4" and outcome.result["usage"]["total_tokens"] == 6
    assert deadline(engine, rid) == before
    assert invoked == [1, 2] and len(runtime.provider.requests) == 2
    assert [m.result.data for m in runtime.provider.requests[-1].messages[-2:]] == [2, 4]
    assert not finish(store, claim, outcome)
    assert finish(store, resumed, outcome)
    assert not finish(store, resumed, outcome)
    assert [m["content"] for m in history(client, chat)] == ["double", "2,4"]
    rows = client.get(f"/runs/{rid}/steps").json()
    assert [r["attempt"] for r in rows] == [1] * boundary + [2] * (4 - boundary)


def test_unconfirmed_tool_is_never_requeued(job, engine, client, monkeypatch):
    store, claim, request, _ = job
    runtime, invoked = scripted_worker()
    journal = Journal(engine, claim)
    original = journal.finish

    def lose_tool_result(step, result, *args):
        if "call_id" in result:
            raise WorkerLost
        original(step, result, *args)

    monkeypatch.setattr(journal, "finish", lose_tool_result)
    with pytest.raises(WorkerLost):
        runtime.run(request, journal=journal)
    assert invoked == [1]
    failed = expire(store, claim)
    assert failed.status == "failed" and failed.error.code == "execution_uncertain"
    assert store.claim(failed.id, 60) is None and len(event_ids(engine, failed.id)) == 1
    assert client.get(f"/runs/{failed.id}/steps").json()[-1]["status"] == "running"


@pytest.mark.parametrize("exhausted", ["time", "recoveries"])
def test_recovery_budgets(job, engine, monkeypatch, exhausted):
    store, claim, request, _ = job
    runtime, invoked = scripted_worker()
    journal = Journal(engine, claim)
    original = journal.finish

    def lose_worker(*args, **kwargs):
        original(*args, **kwargs)
        raise WorkerLost

    monkeypatch.setattr(journal, "finish", lose_worker)
    if exhausted == "recoveries":
        runtime.limits.max_recoveries = 0
    with pytest.raises(WorkerLost):
        runtime.run(request, journal=journal)
    if exhausted == "time":
        with engine.begin() as conn:
            conn.execute(text("UPDATE checkpoints SET deadline=clock_timestamp()-interval '1 second'"))
    failed = expire(store, claim)
    assert failed.status == "failed" and not invoked
    assert len(event_ids(engine, failed.id)) == 1


CRASH_AFTER_MODEL = """
import os
from agent_platform.storage.trace import Journal
from agent_platform.worker.__main__ import main

original = Journal.finish

def die_after_commit(self, *args, **kwargs):
    original(self, *args, **kwargs)
    os._exit(77)

Journal.finish = die_after_commit
main()
"""


def test_worker_crash_after_model_recovers_via_outbox(stack, model_service, redis_proxy):
    url, requests, _ = model_service
    stack.env.update(AGENT_MODEL_BASE_URL=url, AGENT_MODEL_API_KEY="local-test-key",
                     AGENT_MODEL_MODEL="local-model", AGENT_RUNTIME_RETRY_DELAY_SECONDS="0")
    stack.start_api()
    stack.start_dispatcher()
    worker = stack.start("crashing", "-c", CRASH_AFTER_MODEL)
    chat = create(stack.client)
    rid = submit(stack.client, chat, "calculate")
    assert worker.wait(timeout=20) == 77
    assert len(requests) == 1 and stack.get_run(rid)["status"] == "running"
    stack.start_worker()
    final = stack.wait_status(rid, "succeeded")
    assert final["attempt"] == 2 and final["recovery_count"] == 1
    assert len(requests) == 3 and requests[1] == requests[2]
    with stack.client.stream("GET", f"/runs/{rid}/events") as response:
        recovered = [frame for frame in sse_frames(response) if frame["event"] == "run.recovered"]
    assert len(recovered) == 1
    redis_proxy.set()
    assert stack.get_run(rid) == final
    assert [m["content"] for m in history(stack.client, chat)] == ["calculate", "Hello world"]
    steps = stack.client.get(f"/runs/{rid}/steps").json()
    assert [s["attempt"] for s in steps] == [1, 2, 2, 2, 2]
