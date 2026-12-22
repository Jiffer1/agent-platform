"""Keep the newest complete conversation turns within a model's input budget."""
from collections.abc import Callable

from pydantic import PositiveInt
from pydantic_settings import BaseSettings, SettingsConfigDict

from agent_platform.models import ModelError, ModelMessage, ModelRequest


def estimate(request: ModelRequest) -> int:
    """Approximate token upper bound for byte-based tokenizers, including framing."""
    return len(request.model_dump_json().encode("utf-8")) + 16 * (len(request.messages) + len(request.tools)) + 32


class ContextSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_prefix="AGENT_CONTEXT_", extra="ignore")
    max_tokens: PositiveInt = 32768
    output_tokens: PositiveInt = 2048


class ContextManager:
    def __init__(self, settings: ContextSettings | None = None, *,
                 counter: Callable[[ModelRequest], int] = estimate):
        settings = settings or ContextSettings()
        self.output_tokens = settings.output_tokens
        self.input_tokens = settings.max_tokens - settings.output_tokens
        self.estimate = counter

    def select(self, request: ModelRequest) -> ModelRequest:
        """Drop old user/assistant pairs only. Never split a tool exchange."""
        messages = request.messages
        last_user = max((i for i, message in enumerate(messages) if message.role == "user"), default=-1)
        starts = [
            i for i in range(last_user - 1)
            if messages[i].role == "user" and isinstance(messages[i + 1], ModelMessage)
            and messages[i + 1].role == "assistant"
        ]

        def without_oldest(count: int) -> ModelRequest:
            removed = {index for start in starts[:count] for index in (start, start + 1)}
            return request.model_copy(update={
                "messages": [m for i, m in enumerate(messages) if i not in removed],
            })

        # A counter must be monotonic when complete turns are removed.
        # Start with the mandatory content to avoid serializing long histories
        # when even the newest user input alone is too large.
        low, high = 0, len(starts)
        selected = without_oldest(high)
        if self.estimate(selected) > self.input_tokens:
            raise ModelError("failure", "context_limit_exceeded", "Required model context exceeds budget")
        while low < high:
            mid = (low + high) // 2
            candidate = without_oldest(mid)
            if self.estimate(candidate) <= self.input_tokens:
                selected, high = candidate, mid
            else:
                low = mid + 1
        return selected
