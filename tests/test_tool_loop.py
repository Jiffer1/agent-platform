from time import sleep

import pytest

from agent_platform.agent import AgentRuntime, RuntimeSettings
from agent_platform.models import ModelCompleted, ModelError, ModelMessage, ModelRequest, TextDelta
from agent_platform.tools import ToolCall, ToolDefinition, ToolExecutor, ToolRegistry


class Script:
    def __init__(self, *rounds):
        self.requests = []
        self.rounds = iter(rounds)

    def stream(self, request):
        self.requests.append(request)
        for event in next(self.rounds):
            if isinstance(event, Exception):
                raise event
            yield event


def batch(*names):
    return [ModelCompleted(reason="tool_calls", tool_calls=[
        ToolCall(id=str(i), name=name, arguments={}) for i, name in enumerate(names)])]


def execute(script, handler, timeout=1, **overrides):
    registry = ToolRegistry()
    registry.register(ToolDefinition(name="calc", description="Test", parameters={"type": "object"}), handler)
    tools = ToolExecutor(registry, timeout_seconds=timeout)
    limits = RuntimeSettings(_env_file=None, retry_delay_seconds=0, **overrides)
    runtime = AgentRuntime(script, tools, limits)
    request = ModelRequest(messages=[ModelMessage(role="user", content="test")])
    outcome = runtime.run(request)
    assert len(request.messages) == 1 and not request.tools
    return outcome


def test_correct_unknown_tool_and_keep_order():
    script = Script(batch("unknown", "calc"), batch("calc"), [TextDelta(text="ok"), ModelCompleted(reason="stop")])
    outcome = execute(script, lambda: 42, max_rounds=3, max_tool_calls=3)
    assert outcome.result == {"text": "ok", "finish_reason": "stop", "usage": None}
    assert script.requests[1].messages[-2].result.error.code == "unknown_tool"
    assert script.requests[1].messages[-1].result.data == 42
    assert len(script.requests[2].messages) == 6


@pytest.mark.parametrize("limits, code", [
    ({"max_rounds": 1}, "round_limit_exceeded"),
    ({"max_tool_calls": 1}, "tool_limit_exceeded"),
])
def test_atomic_budget(limits, code):
    invoked = []
    outcome = execute(Script(batch("calc", "calc")), lambda: invoked.append(1), **limits)
    assert outcome.error.code == code and not invoked


def test_uncertain_tool():
    outcome = execute(Script(batch("calc")), lambda: sleep(.05), timeout=.001)
    assert outcome.error.code == "execution_uncertain"


def test_deadline_prevents_queued_tools():
    invoked = []

    def slow():
        invoked.append(1)
        sleep(.10)

    outcome = execute(Script(batch("calc", "calc")), slow, timeout_seconds=.05)
    assert outcome.error.code == "run_timeout" and invoked == [1]


@pytest.mark.parametrize("events, count, code", [
    ([ModelError("safe_retry", "rate_limited", "Limited")], 3, "rate_limited"),
    ([ModelError("blocked", "external_condition", "Paused")], 2, "external_condition"),
    ([TextDelta(text="partial"), ModelError("safe_retry", "limited", "Limited")], 2, "stream_interrupted"),
])
def test_second_round_failure_never_replays_tools(events, count, code):
    script = Script(batch("calc"), events, events)
    invoked = []
    outcome = execute(script, lambda: invoked.append(1), max_retries=1)
    assert outcome.kind == "failure" and outcome.error.code == code
    assert len(script.requests) == count and invoked == [1]
