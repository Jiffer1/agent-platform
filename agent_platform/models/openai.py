"""Streaming Chat Completions adapter with conservative failure semantics."""
import json
from collections.abc import Generator, Iterator
from dataclasses import dataclass

import httpx
from agent_platform.config import ModelSettings
from agent_platform.context import ContextSettings
from agent_platform.models import (
    AssistantToolMessage, ModelCompleted, ModelError, ModelEvent, ModelRequest,
    ModelUsage, TextDelta, ToolResultMessage,
)
from agent_platform.tools import ToolCall


def _invalid_response() -> ModelError:
    return ModelError("failure", "invalid_response", "Invalid or unsupported model response")


def _sse_data(response: httpx.Response) -> Iterator[str]:
    data = []
    for line in response.iter_lines():
        if not line:
            if data:
                yield "\n".join(data)
                data.clear()
        elif line.startswith("data:"):
            data.append(line[5:].removeprefix(" "))
    # An event without its terminating blank line is incomplete.


@dataclass
class _ToolCallParts:
    id: str = ""
    name: str = ""
    arguments: str = ""

    def append(self, delta: dict) -> None:
        if delta.get("type") not in (None, "function"):
            raise _invalid_response()
        # A second introduction of the same index is ambiguous. Continuations
        # carry fragments without introducing a new function call.
        if self.id and delta.get("id") and delta.get("type") == "function":
            raise _invalid_response()
        function = delta.get("function")
        if function is None:
            function = {}
        if not isinstance(function, dict):
            raise _invalid_response()
        for field, fragment in (("id", delta.get("id")), ("name", function.get("name")),
                                ("arguments", function.get("arguments"))):
            if fragment is not None:
                if not isinstance(fragment, str):
                    raise _invalid_response()
                setattr(self, field, getattr(self, field) + fragment)

    def complete(self) -> ToolCall:
        arguments = json.loads(self.arguments)
        if not self.id.strip() or not self.name.strip() or not isinstance(arguments, dict):
            raise _invalid_response()
        # Reject non-finite values and unpaired Unicode surrogates before returning JSON.
        json.dumps(arguments, ensure_ascii=False, allow_nan=False).encode("utf-8")
        self.id.encode("utf-8")
        self.name.encode("utf-8")
        return ToolCall(id=self.id, name=self.name, arguments=arguments)


def _append_tool_deltas(parts: dict[int, _ToolCallParts], deltas: list) -> None:
    if not isinstance(deltas, list):
        raise _invalid_response()
    seen = set()
    for delta in deltas:
        index = delta["index"]
        if type(index) is not int or index < 0 or index in seen:
            raise _invalid_response()
        seen.add(index)
        parts.setdefault(index, _ToolCallParts()).append(delta)


def _complete_tools(parts: dict[int, _ToolCallParts]) -> list[ToolCall]:
    if not parts or sorted(parts) != list(range(len(parts))):
        raise _invalid_response()
    calls = [parts[index].complete() for index in sorted(parts)]
    if len({call.id for call in calls}) != len(calls):
        raise _invalid_response()
    return calls


def _events(response: httpx.Response, *, allow_tools: bool) -> Generator[ModelEvent, None, None]:
    reason = None
    usage = None
    tool_parts: dict[int, _ToolCallParts] = {}
    for data in _sse_data(response):
        if data == "[DONE]":
            if reason is None:
                raise _invalid_response()
            try:
                calls = _complete_tools(tool_parts) if reason == "tool_calls" else []
                completed = ModelCompleted(reason=reason, usage=usage, tool_calls=calls)
            except (ValueError, TypeError):
                raise _invalid_response() from None
            yield completed
            return
        try:
            chunk = json.loads(data)
            if not isinstance(chunk, dict) or chunk.get("error") is not None:
                raise _invalid_response()
            if chunk.get("usage") is not None:
                counts = chunk["usage"]
                usage = ModelUsage(
                    input_tokens=counts["prompt_tokens"],
                    output_tokens=counts["completion_tokens"],
                    total_tokens=counts["total_tokens"],
                )
            choices = chunk["choices"]
            if not isinstance(choices, list) or len(choices) > 1:
                raise _invalid_response()
            if not choices:
                continue
            choice = choices[0]
            if choice.get("index", 0) != 0 or reason is not None:
                raise _invalid_response()
            delta = choice["delta"]
            if delta.get("function_call") or delta.get("refusal"):
                raise _invalid_response()
            tool_deltas = delta.get("tool_calls")
            if tool_deltas is not None:
                if not isinstance(tool_deltas, list) or (tool_deltas and not allow_tools):
                    raise _invalid_response()
                _append_tool_deltas(tool_parts, tool_deltas)
            content = delta.get("content")
            if content is not None and not isinstance(content, str):
                raise _invalid_response()
            finish = choice.get("finish_reason")
            if finish is not None:
                if finish not in ("stop", "length", "tool_calls"):
                    raise _invalid_response()
                if (finish == "tool_calls") != bool(tool_parts):
                    raise _invalid_response()
                reason = finish
        except (ValueError, TypeError, KeyError, AttributeError):
            raise _invalid_response() from None
        if content:
            yield TextDelta(text=content)
    raise ModelError("failure", "stream_interrupted", "Model stream ended before completion")


def _request_messages(request: ModelRequest) -> list[dict]:
    messages = []
    for message in request.messages:
        if isinstance(message, AssistantToolMessage):
            messages.append({"role": "assistant", "content": message.content, "tool_calls": [
                {"id": call.id, "type": "function", "function": {
                    "name": call.name, "arguments": json.dumps(call.arguments, ensure_ascii=False, allow_nan=False),
                }} for call in message.tool_calls
            ]})
        elif isinstance(message, ToolResultMessage):
            messages.append({"role": "tool", "tool_call_id": message.result.call_id,
                             "content": message.result.model_dump_json(exclude={"call_id"})})
        else:
            messages.append(message.model_dump())
    return messages


def _check_status(status: int) -> None:
    if status == 200:
        return
    if status == 429:
        raise ModelError("safe_retry", "rate_limited", "Model request was rate limited")
    if status in (401, 403):
        raise ModelError("failure", "authentication_failed", "Model authorization failed")
    raise ModelError("failure", "http_error", f"Model request failed with HTTP {status}")


class OpenAICompatibleProvider:
    def __init__(self, settings: ModelSettings, *, transport: httpx.BaseTransport | None = None):
        self.settings = settings
        self.transport = transport

    def stream(self, request: ModelRequest) -> Generator[ModelEvent, None, None]:
        key = self.settings.api_key.get_secret_value()
        try:
            base = httpx.URL(self.settings.base_url)
        except (ValueError, httpx.InvalidURL):
            raise ModelError("failure", "configuration_error", "Invalid model base URL") from None
        if (not key or not self.settings.model.strip() or not base.host
                or base.scheme not in ("http", "https") or base.userinfo or base.query or base.fragment):
            raise ModelError("failure", "configuration_error", "Model settings are incomplete or invalid")
        response_started = False
        try:
            payload = {
                "model": self.settings.model,
                "messages": _request_messages(request),
                "stream": True,
                "max_tokens": ContextSettings().output_tokens,
            }
            if request.tools:
                payload["tools"] = [{"type": "function", "function": tool.model_dump()} for tool in request.tools]
            if self.settings.include_usage:
                payload["stream_options"] = {"include_usage": True}
            with httpx.Client(timeout=self.settings.timeout_seconds, transport=self.transport) as client:
                with client.stream(
                    "POST", str(base).rstrip("/") + "/chat/completions",
                    headers={"Authorization": f"Bearer {key}", "Accept": "text/event-stream"},
                    json=payload,
                ) as response:
                    response_started = True
                    _check_status(response.status_code)
                    if response.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "text/event-stream":
                        raise _invalid_response()
                    response.encoding = "utf-8"
                    # Close the connection before exposing the terminal event.
                    for event in _events(response, allow_tools=bool(request.tools)):
                        if isinstance(event, ModelCompleted):
                            break
                        yield event
            yield event
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
            if response_started:
                raise ModelError("failure", "stream_interrupted", "Model stream connection failed") from None
            raise ModelError("safe_retry", "connection_failed", "Model connection could not be established") from None
        except httpx.TimeoutException:
            raise ModelError("failure", "timeout", "Model request timed out") from None
        except (httpx.HTTPError, ValueError):
            raise ModelError("failure", "transport_error", "Model request or stream failed") from None
