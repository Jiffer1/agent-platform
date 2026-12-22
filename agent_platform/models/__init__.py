"""Provider-independent model streaming interfaces."""
from collections.abc import Generator
from typing import Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field, model_validator

from agent_platform.tools import ToolCall, ToolDefinition, ToolResult


class ModelMessage(BaseModel):
    model_config = ConfigDict(extra="forbid")
    role: Literal["system", "user", "assistant"]
    content: str


class AssistantToolMessage(BaseModel):
    model_config = ConfigDict(extra="forbid")
    role: Literal["assistant"] = "assistant"
    content: str | None = None
    tool_calls: list[ToolCall] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_call_ids(self) -> "AssistantToolMessage":
        if len({call.id for call in self.tool_calls}) != len(self.tool_calls):
            raise ValueError("duplicate tool call ID")
        return self


class ToolResultMessage(BaseModel):
    model_config = ConfigDict(extra="forbid")
    role: Literal["tool"] = "tool"
    result: ToolResult


class ModelRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    messages: list[ModelMessage | AssistantToolMessage | ToolResultMessage] = Field(min_length=1)
    tools: list[ToolDefinition] = Field(default_factory=list, exclude_if=lambda tools: not tools)


class ModelUsage(BaseModel):
    input_tokens: int = Field(ge=0, strict=True)
    output_tokens: int = Field(ge=0, strict=True)
    total_tokens: int = Field(ge=0, strict=True)


class TextDelta(BaseModel):
    kind: Literal["text_delta"] = "text_delta"
    text: str


class ModelCompleted(BaseModel):
    kind: Literal["completed"] = "completed"
    reason: Literal["stop", "length", "tool_calls"]
    usage: ModelUsage | None = None
    tool_calls: list[ToolCall] = Field(default_factory=list, exclude_if=lambda calls: not calls)

    @model_validator(mode="after")
    def validate_tool_calls(self) -> "ModelCompleted":
        if (self.reason == "tool_calls") != bool(self.tool_calls):
            raise ValueError("tool calls must match completion reason")
        if len({call.id for call in self.tool_calls}) != len(self.tool_calls):
            raise ValueError("duplicate tool call ID")
        return self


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
