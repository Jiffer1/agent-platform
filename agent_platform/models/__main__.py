"""Optional live smoke test: python -m agent_platform.models 'Hello'."""
import argparse
import json
import sys
from contextlib import closing

import httpx

from agent_platform.config import ModelSettings
from agent_platform.models import ModelError, ModelMessage, ModelRequest, TextDelta
from agent_platform.models.openai import OpenAICompatibleProvider
from agent_platform.tools import ToolDefinition


def _mock_tool_response(request: httpx.Request) -> httpx.Response:
    chunks = [
        {"choices": [{"index": 0, "delta": {"tool_calls": [{"index": 0, "id": "demo-call",
            "type": "function", "function": {"name": "add", "arguments": '{"a":2,'}}]},
            "finish_reason": None}]},
        {"choices": [{"index": 0, "delta": {"tool_calls": [{"index": 0,
            "function": {"arguments": '"b":3}'}}]}, "finish_reason": "tool_calls"}]},
    ]
    body = "".join("data: " + json.dumps(chunk) + "\n\n" for chunk in chunks) + "data: [DONE]\n\n"
    return httpx.Response(200, headers={"content-type": "text/event-stream"}, text=body)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prompt")
    parser.add_argument("--tool-demo", action="store_true", help="Advertise an add tool without executing it")
    parser.add_argument("--mock", action="store_true", help="Use a deterministic simulated tool response")
    args = parser.parse_args()
    if args.mock and not args.tool_demo:
        parser.error("--mock requires --tool-demo")
    tools = []
    if args.tool_demo:
        tools.append(ToolDefinition(name="add", description="Add two integers", parameters={
            "type": "object", "properties": {"a": {"type": "integer"}, "b": {"type": "integer"}},
            "required": ["a", "b"], "additionalProperties": False,
        }))
    if args.mock:
        provider = OpenAICompatibleProvider(ModelSettings(
            _env_file=None, base_url="https://example.test/v1", api_key="mock", model="mock",
        ), transport=httpx.MockTransport(_mock_tool_response))
    else:
        provider = OpenAICompatibleProvider(ModelSettings())
    request = ModelRequest(messages=[ModelMessage(role="user", content=args.prompt)], tools=tools)
    try:
        with closing(provider.stream(request)) as events:
            for event in events:
                if isinstance(event, TextDelta):
                    print(event.text, end="", flush=True)
                else:
                    print(f"\n{event.model_dump_json()}")
    except ModelError as error:
        print(f"\n{error.kind}: {error.code}: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
