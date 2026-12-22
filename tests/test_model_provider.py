import json
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import httpx
import pytest

from agent_platform.config import ModelSettings
from agent_platform.models import (
    AssistantToolMessage, ModelCompleted, ModelError, ModelMessage, ModelRequest,
    ModelUsage, TextDelta, ToolResultMessage,
)
from agent_platform.models.openai import OpenAICompatibleProvider
from agent_platform.tools import ToolCall, ToolDefinition, ToolError, ToolResult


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
            "model": "test-model", "stream": True, "max_tokens": 2048,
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


TOOL = ToolDefinition(name="add", description="Add two integers", parameters={
    "type": "object", "properties": {"a": {"type": "integer"}, "b": {"type": "integer"}},
    "required": ["a", "b"], "additionalProperties": False,
})
TOOL_REQUEST = ModelRequest(messages=REQUEST.messages, tools=[TOOL])


def tool_frame(deltas, *, content=None, finish=None):
    return "data: " + json.dumps({"choices": [{"index": 0, "delta": {
        "content": content, "tool_calls": deltas,
    }, "finish_reason": finish}]}) + "\n\n"


def tool_delta(index=0, *, id=None, name=None, arguments=None, type=None):
    return {"index": index, "id": id, "type": type, "function": {"name": name, "arguments": arguments}}


def test_single_tool_call_and_followup_result_serialization():
    stream = FragmentedStream(tool_frame([
        tool_delta(id="call_", name="ad", arguments='{"a":', type="function"),
    ], content="calculating") + tool_frame([
        tool_delta(id="one", name="d", arguments='2,"b":3}'),
    ], finish="tool_calls") + DONE)

    def handler(request):
        body = json.loads(request.content)
        assert body["tools"] == [{"type": "function", "function": TOOL.model_dump()}]
        assert body["messages"] == [message.model_dump() for message in REQUEST.messages]
        return streaming(stream)

    events = provider(handler).stream(TOOL_REQUEST)
    assert next(events) == TextDelta(text="calculating")
    assert not stream.closed
    completed = next(events)
    assert completed == ModelCompleted(reason="tool_calls", tool_calls=[
        ToolCall(id="call_one", name="add", arguments={"a": 2, "b": 3}),
    ])
    assert stream.closed and list(events) == []

    for result in [ToolResult(call_id="call_one", data=5), ToolResult(
        call_id="call_one", error=ToolError(code="execution_error", message="Tool execution failed"),
    )]:
        followup = ModelRequest(messages=[*REQUEST.messages, AssistantToolMessage(
            content="calculating", tool_calls=completed.tool_calls,
        ), ToolResultMessage(result=result)], tools=[TOOL])
        assert ModelRequest.model_validate_json(followup.model_dump_json()) == followup

        def followup_handler(request):
            messages = json.loads(request.content)["messages"]
            assert messages[-2] == {"role": "assistant", "content": "calculating", "tool_calls": [{
                "id": "call_one", "type": "function", "function": {
                    "name": "add", "arguments": json.dumps({"a": 2, "b": 3}),
                },
            }]}
            assert messages[-1]["role"] == "tool"
            assert messages[-1]["tool_call_id"] == "call_one"
            assert json.loads(messages[-1]["content"]) == result.model_dump(exclude={"call_id"})
            return streaming(FragmentedStream(frame("finished") + frame(finish="stop") + DONE))

        assert list(provider(followup_handler).stream(followup)) == [
            TextDelta(text="finished"), ModelCompleted(reason="stop"),
        ]


def test_interleaved_tool_calls_order_and_usage():
    counts = {"prompt_tokens": 3, "completion_tokens": 7, "total_tokens": 10}
    data = tool_frame([tool_delta(1, id="second", name="unregistered", arguments='{"x":', type="function")])
    data += tool_frame([tool_delta(0, id="first", name="ad", arguments='{"a":1,', type="function"),
                        tool_delta(1, arguments="true}")], content="working")
    data += tool_frame([tool_delta(0, name="d", arguments='"b":4}')], finish="tool_calls")
    data += "data: " + json.dumps({"choices": [], "usage": counts}) + "\n\n" + DONE
    stream = FragmentedStream(data)
    assert list(provider(lambda request: streaming(stream)).stream(TOOL_REQUEST)) == [
        TextDelta(text="working"), ModelCompleted(reason="tool_calls", usage=ModelUsage(
            input_tokens=3, output_tokens=7, total_tokens=10,
        ), tool_calls=[ToolCall(id="first", name="add", arguments={"a": 1, "b": 4}),
                       ToolCall(id="second", name="unregistered", arguments={"x": True})]),
    ]
    assert stream.closed


@pytest.mark.parametrize("deltas", [
    [], [tool_delta(id="x", name="add", arguments="{")],
    [tool_delta(id="x", name="add", arguments="[]")],
    [tool_delta(id="x", name="add", arguments='{"a":NaN}')],
    [tool_delta(id="x", name="add", arguments='{"a":1e999}')],
    [tool_delta(id="x", name="add")], [tool_delta(name="add", arguments="{}")],
    [tool_delta(id="x", arguments="{}")], [tool_delta(1, id="x", name="add", arguments="{}")],
    [tool_delta(True, id="x", name="add", arguments="{}")],
    [tool_delta(-1, id="x", name="add", arguments="{}")],
    [tool_delta(id="x", name="add", arguments="{}", type="other")],
    [tool_delta(id="x", name="add", arguments="{}"), tool_delta(id="y", name="add", arguments="{}")],
    [tool_delta(0, id="x", name="add", arguments="{}"), tool_delta(1, id="x", name="add", arguments="{}")],
    [tool_delta(id=123, name="add", arguments="{}")],
    [tool_delta(id="x", name="add", arguments={})],
])
def test_invalid_tool_calls_never_complete(deltas):
    stream = FragmentedStream(frame("partial") + tool_frame(deltas, finish="tool_calls") + DONE)
    events = provider(lambda request: streaming(stream)).stream(TOOL_REQUEST)
    assert next(events) == TextDelta(text="partial")
    with pytest.raises(ModelError) as caught:
        next(events)
    assert (caught.value.kind, caught.value.code) == ("failure", "invalid_response")
    assert stream.closed


@pytest.mark.parametrize(("tail", "error", "code"), [
    ("", None, "stream_interrupted"),
    (tool_frame([], finish="tool_calls"), None, "stream_interrupted"),
    (DONE, None, "invalid_response"),
    (tool_frame([], finish="stop") + DONE, None, "invalid_response"),
    (tool_frame([], finish="length") + DONE, None, "invalid_response"),
    (tool_frame([tool_delta(id="other", name="add", type="function")], finish="tool_calls") + DONE,
     None, "invalid_response"),
    (tool_frame([], finish="tool_calls"), httpx.ReadTimeout("secret-test-key"), "timeout"),
])
def test_tool_stream_failure_never_delivers_completion(tail, error, code):
    stream = FragmentedStream(tool_frame([tool_delta(id="x", name="add", arguments="{}", type="function")],
                                         content="partial") + tail, error)
    events = provider(lambda request: streaming(stream)).stream(TOOL_REQUEST)
    assert next(events) == TextDelta(text="partial")
    with pytest.raises(ModelError) as caught:
        next(events)
    assert (caught.value.kind, caught.value.code) == ("failure", code)
    assert stream.closed


def test_tool_protocol_over_local_http():
    requests = []
    responses = [
        tool_frame([tool_delta(0, id="first", name="add", arguments='{"a":1,', type="function"),
                    tool_delta(1, id="second", name="add", arguments='{"a":4,', type="function")])
        + tool_frame([tool_delta(1, arguments='"b":5}'), tool_delta(0, arguments='"b":2}')],
                     finish="tool_calls") + DONE,
        frame("Results received") + frame(finish="stop") + DONE,
    ]

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            requests.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            body = responses[len(requests) - 1].encode()
            for offset in range(0, len(body), 13):
                self.wfile.write(body[offset:offset + 13])
                self.wfile.flush()

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            model = OpenAICompatibleProvider(ModelSettings(
                base_url=f"http://127.0.0.1:{server.server_port}/v1", api_key="mock", model="mock",
            ))
            completed, = model.stream(TOOL_REQUEST)
            assert [call.id for call in completed.tool_calls] == ["first", "second"]
            assert [call.arguments for call in completed.tool_calls] == [{"a": 1, "b": 2}, {"a": 4, "b": 5}]
            followup = ModelRequest(messages=[*TOOL_REQUEST.messages,
                AssistantToolMessage(tool_calls=completed.tool_calls),
                ToolResultMessage(result=ToolResult(call_id="first", data=3)),
                ToolResultMessage(result=ToolResult(call_id="second", data=9)),
            ], tools=TOOL_REQUEST.tools)
            assert list(model.stream(followup)) == [TextDelta(text="Results received"), ModelCompleted(reason="stop")]
            assert requests[0]["tools"][0]["function"]["name"] == "add"
            assert [message["tool_call_id"] for message in requests[1]["messages"][-2:]] == ["first", "second"]
        finally:
            server.shutdown()
            thread.join()
