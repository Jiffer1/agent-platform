"""Provider-independent, bounded model and tool loop."""
from contextlib import closing
from time import monotonic, sleep

from pydantic import NonNegativeFloat, NonNegativeInt, PositiveFloat, PositiveInt
from pydantic_settings import BaseSettings, SettingsConfigDict

from agent_platform.context import ContextManager
from agent_platform.contracts import ExecutionFailure, ExecutionSuccess, RunError
from agent_platform.events import EventSink, safely_notify
from agent_platform.models import (
    AssistantToolMessage, ModelCompleted, ModelError, ModelProvider, ModelRequest,
    TextDelta, ToolResultMessage,
)
from agent_platform.tools import ToolExecutor, ToolResult
from agent_platform.storage.checkpoint import prepare


class RuntimeSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_prefix="AGENT_RUNTIME_",
                                      extra="ignore", allow_inf_nan=False)
    max_recoveries: NonNegativeInt = 2
    max_rounds: PositiveInt = 10
    max_tool_calls: NonNegativeInt = 20
    max_retries: NonNegativeInt = 3
    timeout_seconds: PositiveFloat = 300
    retry_delay_seconds: NonNegativeFloat = 1
    tool_concurrency: PositiveInt = 4
    tool_timeout_seconds: PositiveFloat = 10


def _check_time(deadline: float) -> None:
    if monotonic() >= deadline:
        raise ModelError("failure", "run_timeout", "Run time budget exhausted")


class AgentRuntime:
    def __init__(self, provider: ModelProvider, tools: ToolExecutor | None = None,
                 limits: RuntimeSettings | None = None, context: ContextManager | None = None):
        self.context = context or ContextManager()
        self.provider = provider
        self.tools = tools
        self.limits = limits or RuntimeSettings()

    def _stream(self, request, emit, deadline) -> tuple[str, ModelCompleted]:
        parts: list[str] = []
        completed = None
        _check_time(deadline)
        try:
            with closing(self.provider.stream(request)) as events:
                for event in events:
                    _check_time(deadline)
                    if completed is not None:
                        raise ModelError("failure", "invalid_response", "Unexpected event after model completion")
                    if isinstance(event, TextDelta):
                        parts.append(event.text)
                        emit("model.text_delta", text=event.text)
                    elif isinstance(event, ModelCompleted):
                        completed = event
                    else:
                        raise ModelError("failure", "invalid_response", "Unknown model event")
        except ModelError as error:
            if (parts or completed is not None) and error.kind != "failure":
                error = ModelError("failure", "stream_interrupted", "Model stream failed after output")
            error.partial_text = "".join(parts)
            raise error from None
        if completed is None:
            raise ModelError("failure", "stream_interrupted", "Model stream ended before completion")
        text = "".join(parts)
        try:
            text.encode("utf-8")
            if "\x00" in text:
                raise ValueError("NUL character")
        except ValueError:
            raise ModelError("failure", "invalid_response", "Model text cannot be stored as JSON") from None
        return text, completed

    def _model_round(self, request, number, emit, deadline, journal):
        retries = journal.progress["retries"] if journal else 0
        while True:
            _check_time(deadline)
            if journal:
                settings = getattr(self.provider, "settings", None)
                step = journal.start(number, request, getattr(settings, "model", "unknown"),
                                     type(self.provider).__name__)
            try:
                answer, completion = self._stream(request, emit, deadline)
                if journal:
                    journal.finish(step, {"text": answer, **completion.model_dump(mode="json")})
                return answer, completion
            except ModelError as error:
                if journal:
                    partial = getattr(error, "partial_text", "")
                    journal.finish(step, {"text": partial} if partial else None,
                                   {"kind": error.kind, "code": error.code, "message": str(error)})
                if number == 1 or error.kind == "failure":
                    raise
                # Once tools ran, a Run-level retry or resume would repeat them.
                if error.kind != "safe_retry" or retries >= self.limits.max_retries:
                    raise ModelError("failure", error.code, str(error)) from None
                retries += 1
                delay = self.limits.retry_delay_seconds * retries
                emit("model.retrying", retry=retries, code=error.code, delay_seconds=delay)
                sleep(max(0, min(delay, deadline - monotonic())))

    def run(self, request: ModelRequest, *, journal=None, publish: EventSink | None = None) -> ExecutionSuccess | ExecutionFailure:
        try:
            return self._loop(request, publish, journal)
        except ModelError as error:
            return ExecutionFailure(kind=error.kind, error=RunError(code=error.code, message=str(error)))

    def _loop(self, request, publish, journal):
        deadline = monotonic() + self.limits.timeout_seconds
        definitions = self.tools.registry.definitions() if self.tools else []
        if journal:
            deadline = prepare(journal, self, definitions)
        history = list(request.messages)
        used = 0
        usage = {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0}

        for number in range(1, self.limits.max_rounds + 1):
            def emit(kind, **data):
                if publish is not None:
                    safely_notify(publish, kind, {"round": number, **data})

            current = self.context.select(ModelRequest(messages=history, tools=definitions))
            stored = journal.models.get(number) if journal else None
            if stored:
                text = stored["text"]
                completed = ModelCompleted.model_validate(stored)
            else:
                text, completed = self._model_round(current, number, emit, deadline, journal)
            tokens = completed.usage.model_dump() if completed.usage else None
            if not stored:
                emit("model.completed", finish_reason=completed.reason, usage=tokens)
            if tokens is None:
                usage = None
            elif usage is not None:
                for key in usage:
                    usage[key] += tokens[key]

            _check_time(deadline)
            calls = completed.tool_calls
            if not calls:
                return ExecutionSuccess(result={"text": text, "finish_reason": completed.reason, "usage": usage})
            if number == self.limits.max_rounds:
                raise ModelError("failure", "round_limit_exceeded", "Model round budget exhausted")
            if self.tools is None or used + len(calls) > self.limits.max_tool_calls:
                raise ModelError("failure", "tool_limit_exceeded", "Tool batch exceeds remaining budget")
            used += len(calls)
            prior = journal.results if journal else {}
            pending = [c for c in calls if (number, c.id) not in prior]
            for call in pending:
                emit("tool.requested", call_id=call.id, name=call.name)
            _check_time(deadline)
            fresh = self.tools.execute_batch_sync(pending, deadline=deadline, journal=journal,
                                                  number=number) if pending else []
            by_id = {r.call_id: r for r in fresh}
            results = [by_id.get(c.id) or ToolResult.model_validate(prior[number, c.id]) for c in calls]
            for call, result in zip(pending, fresh, strict=True):
                if result.error:
                    emit("tool.failed", call_id=call.id, name=call.name, code=result.error.code)
                else:
                    # Only the built-in integer calculator has a public result summary.
                    summary = result.data if call.name == "add" and type(result.data) is int else None
                    emit("tool.completed", call_id=call.id, name=call.name, result=summary)
            if any(r.error and r.error.code == "execution_uncertain" for r in results):
                raise ModelError("failure", "execution_uncertain", "Tool execution outcome uncertain")
            _check_time(deadline)
            history.append(AssistantToolMessage(content=text or None, tool_calls=calls))
            history.extend(ToolResultMessage(result=r) for r in results)
