"""Streaming Chat Completions adapter with conservative failure semantics."""
import json
from collections.abc import Generator, Iterator

import httpx
from agent_platform.config import ModelSettings
from agent_platform.models import ModelCompleted, ModelError, ModelEvent, ModelRequest, ModelUsage, TextDelta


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


def _events(response: httpx.Response) -> Generator[ModelEvent, None, None]:
    reason = None
    usage = None
    for data in _sse_data(response):
        if data == "[DONE]":
            if reason is None:
                raise _invalid_response()
            yield ModelCompleted(reason=reason, usage=usage)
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
            if delta.get("tool_calls") or delta.get("function_call") or delta.get("refusal"):
                raise _invalid_response()
            content = delta.get("content")
            if content is not None and not isinstance(content, str):
                raise _invalid_response()
            finish = choice.get("finish_reason")
            if finish is not None:
                if finish not in ("stop", "length"):
                    raise _invalid_response()
                reason = finish
        except (ValueError, TypeError, KeyError, AttributeError):
            raise _invalid_response() from None
        if content:
            yield TextDelta(text=content)
    raise ModelError("failure", "stream_interrupted", "Model stream ended before completion")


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
        payload = {
            "model": self.settings.model,
            "messages": [message.model_dump() for message in request.messages],
            "stream": True,
        }
        if self.settings.include_usage:
            payload["stream_options"] = {"include_usage": True}
        response_started = False
        try:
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
                    for event in _events(response):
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
