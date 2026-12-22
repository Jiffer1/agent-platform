"""Optional live smoke test: python -m agent_platform.models 'Hello'."""
import argparse
import sys
from contextlib import closing

from agent_platform.config import ModelSettings
from agent_platform.models import ModelError, ModelMessage, ModelRequest, TextDelta
from agent_platform.models.openai import OpenAICompatibleProvider


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prompt")
    args = parser.parse_args()
    provider = OpenAICompatibleProvider(ModelSettings())
    request = ModelRequest(messages=[ModelMessage(role="user", content=args.prompt)])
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
