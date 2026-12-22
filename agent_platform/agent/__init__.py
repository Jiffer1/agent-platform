"""Provider-independent single-call Agent Runtime."""
from contextlib import closing

from agent_platform.contracts import ExecutionFailure, ExecutionSuccess, RunError
from agent_platform.events import EventSink, safely_notify
from agent_platform.models import ModelCompleted, ModelError, ModelProvider, ModelRequest, TextDelta


class AgentRuntime:
    def __init__(self, provider: ModelProvider):
        self.provider = provider

    def run(self, request: ModelRequest, *, publish: EventSink | None = None) -> ExecutionSuccess | ExecutionFailure:
        parts: list[str] = []
        completed: ModelCompleted | None = None
        try:
            with closing(self.provider.stream(request)) as events:
                for event in events:
                    if completed is not None:
                        raise ModelError("failure", "invalid_response", "Unexpected event after model completion")
                    if isinstance(event, TextDelta):
                        parts.append(event.text)
                        if publish is not None:
                            safely_notify(publish, "model.text_delta", {"text": event.text})
                    elif isinstance(event, ModelCompleted):
                        completed = event
                    else:
                        raise ModelError("failure", "invalid_response", "Unknown model event")
            if completed is None:
                raise ModelError("failure", "stream_interrupted", "Model stream ended before completion")
            if publish is not None:
                safely_notify(publish, "model.completed", {"finish_reason": completed.reason,
                    "usage": completed.usage.model_dump() if completed.usage is not None else None})
        except ModelError as error:
            if (parts or completed is not None) and error.kind != "failure":
                return ExecutionFailure(kind="failure", error=RunError(
                    code="stream_interrupted", message="Model stream failed after output"))
            return ExecutionFailure(kind=error.kind, error=RunError(code=error.code, message=str(error)))

        text = "".join(parts)
        try:
            text.encode("utf-8")
            if "\x00" in text:
                raise ValueError("NUL character")
        except ValueError:
            return ExecutionFailure(kind="failure", error=RunError(
                code="invalid_response", message="Model text cannot be stored as JSON"))
        return ExecutionSuccess(result={
            "text": text,
            "finish_reason": completed.reason,
            "usage": completed.usage.model_dump() if completed.usage is not None else None,
        })
