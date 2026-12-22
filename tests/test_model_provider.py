import json
from contextlib import closing

import httpx
import pytest

from agent_platform.config import ModelSettings
from agent_platform.models import ModelCompleted, ModelError, ModelMessage, ModelRequest, ModelUsage, TextDelta
from agent_platform.models.openai import OpenAICompatibleProvider


REQUEST = ModelRequest(messages=[
    ModelMessage(role="system", content="Be concise"),
    ModelMessage(role="user", content="Hello"),
])


def frame(content=None, finish=None):
    return "data: " + json.dumps({"choices": [{
        "index": 0, "delta": {"content": content}, "finish_reason": finish,
    }]}) + "\r\n\r\n"


DONE = "data: [DONE]\r\n\r\n"


class FragmentedStream(httpx.SyncByteStream):
    def __init__(self, data, error=None):
        self.data = data.encode()
        self.error = error
        self.closed = False

    def __iter__(self):
        for index in range(0, len(self.data), 7):
            yield self.data[index:index + 7]
        if self.error:
            raise self.error

    def close(self):
        self.closed = True


def provider(handler, **settings):
    return OpenAICompatibleProvider(ModelSettings(
        base_url="https://example.test/v1/", api_key="secret-test-key", model="test-model", **settings,
    ), transport=httpx.MockTransport(handler))


def streaming(stream):
    return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=stream)


def test_fragmented_text_messages_and_usage():
    counts = {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}
    stream = FragmentedStream(frame() + frame("你") + frame("好") + frame(finish="stop")
                              + "data: " + json.dumps({"choices": [], "usage": counts}) + "\n\n" + DONE)

    def handler(request):
        assert str(request.url) == "https://example.test/v1/chat/completions"
        assert request.headers["Authorization"] == "Bearer secret-test-key"
        assert json.loads(request.content) == {
            "model": "test-model", "stream": True,
            "messages": [message.model_dump() for message in REQUEST.messages],
            "stream_options": {"include_usage": True},
        }
        return streaming(stream)

    events = provider(handler).stream(REQUEST)
    assert next(events) == TextDelta(text="你")
    assert not stream.closed
    assert next(events) == TextDelta(text="好")
    assert next(events) == ModelCompleted(reason="stop", usage=ModelUsage(input_tokens=3, output_tokens=2, total_tokens=5))
    assert stream.closed
    assert list(events) == []


def test_missing_usage_and_early_close():
    stream = FragmentedStream(frame("hello") + frame(finish="length") + DONE)
    def handler(request):
        assert "stream_options" not in json.loads(request.content)
        return streaming(stream)
    assert list(provider(handler, include_usage=False).stream(REQUEST)) == [TextDelta(text="hello"), ModelCompleted(reason="length")]
    stream = FragmentedStream(frame("hello") + DONE)
    with closing(provider(handler, include_usage=False).stream(REQUEST)) as events:
        assert next(events) == TextDelta(text="hello")
    assert stream.closed


@pytest.mark.parametrize(("status", "kind", "code"), [
    (429, "safe_retry", "rate_limited"), (401, "failure", "authentication_failed"),
    (403, "failure", "authentication_failed"), (500, "failure", "http_error"),
])
def test_http_error_is_sanitized(status, kind, code):
    calls = []
    def handler(request):
        calls.append(request)
        return httpx.Response(status, text="secret-test-key")
    with pytest.raises(ModelError) as caught:
        list(provider(handler).stream(REQUEST))
    assert (caught.value.kind, caught.value.code) == (kind, code)
    assert "secret-test-key" not in str(caught.value)
    assert len(calls) == 1


@pytest.mark.parametrize(("error", "kind", "code"), [
    (httpx.ConnectTimeout, "safe_retry", "connection_failed"),
    (httpx.ReadTimeout, "failure", "timeout"),
    (httpx.WriteTimeout, "failure", "timeout"),
])
def test_request_timeout(error, kind, code):
    def handler(request):
        assert request.extensions["timeout"]["read"] == 7
        raise error("secret-test-key")
    with pytest.raises(ModelError) as caught:
        list(provider(handler, timeout_seconds=7).stream(REQUEST))
    assert (caught.value.kind, caught.value.code) == (kind, code)
    assert "secret-test-key" not in str(caught.value)


@pytest.mark.parametrize(("tail", "error", "code"), [
    ("", None, "stream_interrupted"), (frame(finish="stop"), None, "stream_interrupted"),
    (DONE, None, "invalid_response"), ("data: invalid\n\n", None, "invalid_response"),
    ("data: {\"error\":{\"message\":\"secret-test-key\"}}\n\n", None, "invalid_response"),
    ("", httpx.ReadTimeout("secret-test-key"), "timeout"),
    ("", httpx.RemoteProtocolError("secret-test-key"), "transport_error"),
    ("", httpx.ConnectError("secret-test-key"), "stream_interrupted"),
])
def test_partial_output_then_failure(tail, error, code):
    stream = FragmentedStream(frame("partial") + tail, error)
    events = provider(lambda request: streaming(stream)).stream(REQUEST)
    assert next(events) == TextDelta(text="partial")
    with pytest.raises(ModelError) as caught:
        next(events)
    assert (caught.value.kind, caught.value.code) == ("failure", code)
    assert "secret-test-key" not in str(caught.value)
    assert stream.closed


def test_non_stream_response():
    with pytest.raises(ModelError, match="Invalid or unsupported"):
        list(provider(lambda request: httpx.Response(200, json={"choices": []})).stream(REQUEST))


def test_missing_credentials_do_not_send_request():
    def handler(request):
        pytest.fail("Request sent without credentials")
    model = OpenAICompatibleProvider(
        ModelSettings(api_key="", model="test-model"), transport=httpx.MockTransport(handler),
    )
    with pytest.raises(ModelError) as caught:
        list(model.stream(REQUEST))
    assert caught.value.code == "configuration_error"


def test_unsupported_tool_call_is_not_successful():
    data = {"choices": [{"delta": {"tool_calls": [{"index": 0}]}, "finish_reason": "tool_calls"}]}
    stream = FragmentedStream("data: " + json.dumps(data) + "\n\n" + DONE)
    with pytest.raises(ModelError) as caught:
        list(provider(lambda request: streaming(stream)).stream(REQUEST))
    assert caught.value.kind == "failure"
    assert stream.closed
