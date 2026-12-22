import pytest

from agent_platform.agent import AgentRuntime
from agent_platform.contracts import ExecutionFailure, ExecutionSuccess, RunInput
from agent_platform.models import ModelCompleted, ModelError, ModelMessage, ModelRequest, ModelUsage, TextDelta
from agent_platform.worker.executor import RunExecutor


REQUEST = ModelRequest(messages=[ModelMessage(role="user", content="Hello")])


class FakeProvider:
    def __init__(self, events):
        self.events = events
        self.closed = False
        self.requests = []

    def stream(self, request):
        self.requests.append(request)
        try:
            for event in self.events:
                if isinstance(event, Exception):
                    raise event
                yield event
        finally:
            self.closed = True


@pytest.mark.parametrize("reason, usage", [
    ("stop", ModelUsage(input_tokens=3, output_tokens=2, total_tokens=5)),
    ("length", None),
])
def test_success(reason, usage):
    provider = FakeProvider([TextDelta(text="你"), TextDelta(text="好"), ModelCompleted(reason=reason, usage=usage)])
    result = AgentRuntime(provider).run(REQUEST)
    assert result == ExecutionSuccess(result={
        "text": "你好", "finish_reason": reason, "usage": usage.model_dump() if usage else None,
    })
    assert provider.requests == [REQUEST]
    assert provider.closed


@pytest.mark.parametrize("kind, code", [
    ("safe_retry", "rate_limited"), ("failure", "authentication_failed"), ("blocked", "external_condition"),
])
def test_classified_error(kind, code):
    provider = FakeProvider([ModelError(kind, code, "Safe error summary")])
    outcome = AgentRuntime(provider).run(REQUEST)
    assert isinstance(outcome, ExecutionFailure)
    assert outcome.kind == kind and outcome.error.code == code
    assert outcome.error.message == "Safe error summary"
    assert provider.closed


@pytest.mark.parametrize("events, code", [
    ([TextDelta(text="partial")], "stream_interrupted"),
    ([TextDelta(text="partial"), ModelError("failure", "timeout", "Timed out")], "timeout"),
    ([TextDelta(text="partial"), ModelError("safe_retry", "rate_limited", "Rate limited")], "stream_interrupted"),
    ([ModelCompleted(reason="stop"), ModelCompleted(reason="stop")], "invalid_response"),
    ([ModelCompleted(reason="stop"), TextDelta(text="late")], "invalid_response"),
    ([TextDelta(text="\x00"), ModelCompleted(reason="stop")], "invalid_response"),
])
def test_invalid_or_interrupted_stream(events, code):
    provider = FakeProvider(events)
    outcome = AgentRuntime(provider).run(REQUEST)
    assert isinstance(outcome, ExecutionFailure)
    assert outcome.kind == "failure" and outcome.error.code == code
    assert provider.closed


def test_executor_dispatch_preserves_deterministic_tasks():
    provider = FakeProvider([ModelCompleted(reason="stop")])
    executor = RunExecutor(AgentRuntime(provider))
    assert executor.execute(RunInput(task="echo", payload={"a": 1}), 1) == ExecutionSuccess(result={"a": 1})
    assert executor.execute(RunInput(task="fail"), 1).error.code == "task_failed"
    assert executor.execute(RunInput(task="retry"), 1).kind == "safe_retry"
    assert executor.execute(RunInput(task="block"), 1).kind == "blocked"
    assert provider.requests == []
    result = executor.execute(RunInput(task="agent", payload=REQUEST.model_dump()), 1)
    assert result == ExecutionSuccess(result={"text": "", "finish_reason": "stop", "usage": None})
    assert provider.requests == [REQUEST]


def test_runtime_event_delivery_failure_does_not_change_result():
    provider = FakeProvider([TextDelta(text="one"), TextDelta(text="two"), ModelCompleted(reason="stop")])
    published = []

    def unavailable(kind, data):
        published.append((kind, data))
        raise RuntimeError("private upstream detail")

    outcome = AgentRuntime(provider).run(REQUEST, publish=unavailable)
    assert outcome == ExecutionSuccess(result={"text": "onetwo", "finish_reason": "stop", "usage": None})
    assert [kind for kind, _ in published] == ["model.text_delta", "model.text_delta", "model.completed"]
    assert provider.requests == [REQUEST] and provider.closed
