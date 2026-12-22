"""Provider-independent model streaming interfaces."""
from collections.abc import Generator
from typing import Literal, Protocol

from pydantic import BaseModel, Field


class ModelMessage(BaseModel):
    role: Literal["system", "user", "assistant"]
    content: str


class ModelRequest(BaseModel):
    messages: list[ModelMessage] = Field(min_length=1)


class ModelUsage(BaseModel):
    input_tokens: int = Field(ge=0, strict=True)
    output_tokens: int = Field(ge=0, strict=True)
    total_tokens: int = Field(ge=0, strict=True)


class TextDelta(BaseModel):
    kind: Literal["text_delta"] = "text_delta"
    text: str


class ModelCompleted(BaseModel):
    kind: Literal["completed"] = "completed"
    reason: Literal["stop", "length"]
    usage: ModelUsage | None = None


ModelEvent = TextDelta | ModelCompleted


class ModelError(Exception):
    def __init__(self, kind: Literal["failure", "safe_retry", "blocked"], code: str, message: str):
        super().__init__(message)
        self.kind = kind
        self.code = code


class ModelProvider(Protocol):
    def stream(self, request: ModelRequest) -> Generator[ModelEvent, None, None]:
        """Yield deltas then one completion, or raise ModelError. Close on early exit."""
        ...
