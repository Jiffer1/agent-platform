import pytest

from agent_platform.agent import AgentRuntime
from agent_platform.context import ContextManager, ContextSettings, estimate
from agent_platform.models import ModelCompleted, ModelError, ModelMessage, ModelRequest
from agent_platform.tools import ToolCall, ToolExecutor, create_default_registry


def message(role, content):
    return ModelMessage(role=role, content=content)


SYSTEM = message("system", "Always show the answer")
QUESTION = message("user", "Calculate")
OLD = [message("user", "old"), message("assistant", "answer")]
RECENT = [message("user", "recent"), message("assistant", "reply")]


def context(size, counter=estimate):
    settings = ContextSettings(max_tokens=size + 10, output_tokens=10)
    return ContextManager(settings, counter=counter)


def test_complete_recent_turns_preserve_system_and_input():
    request = ModelRequest(messages=[SYSTEM, *OLD, *RECENT, QUESTION])
    snapshot = request.model_copy(deep=True)
    selected = context(5, lambda r: len(r.messages)).select(request)
    assert selected.messages == [SYSTEM, *RECENT, QUESTION]
    assert request == snapshot
    assert context(6, lambda r: len(r.messages)).select(request) == request


def test_tool_definitions_and_reserved_output_count_against_budget():
    request = ModelRequest(messages=[QUESTION], tools=create_default_registry().definitions())
    assert estimate(request) > estimate(ModelRequest(messages=[QUESTION]))
    assert context(estimate(request)).select(request) == request
    with pytest.raises(ModelError) as exc:
        context(estimate(request) - 1).select(request)
    assert exc.value.code == "context_limit_exceeded"


@pytest.mark.parametrize("capacity", [3, 4])
def test_runtime_rechecks_after_tool_without_replay(capacity):
    requests = []
    events = []

    class Provider:
        def stream(self, request):
            requests.append(request)
            if len(requests) == 1:
                yield ModelCompleted(reason="tool_calls", tool_calls=[
                    ToolCall(id="one", name="add", arguments={"a": 4, "b": 1})])
            else:
                yield ModelCompleted(reason="stop")

    runtime = AgentRuntime(Provider(), ToolExecutor(create_default_registry()),
                           context=context(capacity, lambda r: len(r.messages)))
    request = ModelRequest(messages=[SYSTEM, *OLD, QUESTION])
    result = runtime.run(request, publish=lambda kind, data: events.append(kind))
    assert events.count("tool.completed") == 1
    assert request.messages == [SYSTEM, *OLD, QUESTION]
    if capacity == 3:
        assert result.error.code == "context_limit_exceeded"
        assert len(requests) == 1
    else:
        assert requests[0].messages == request.messages
        system, question, assistant, tool = requests[1].messages
        assert (system, question) == (SYSTEM, QUESTION)
        assert assistant.tool_calls[0].id == tool.result.call_id == "one"
        assert tool.result.data == 5
        assert result.result["finish_reason"] == "stop"
