"""Provider-independent tool contracts and explicit static registration."""
from collections.abc import Callable
from dataclasses import dataclass
from typing import Awaitable, Literal

from jsonschema import Draft202012Validator
from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator


class ToolDefinition(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    name: str = Field(min_length=1)
    description: str
    parameters: dict[str, JsonValue]


class ToolCall(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    arguments: dict[str, JsonValue]


class ToolError(BaseModel):
    code: Literal["unknown_tool", "invalid_arguments", "execution_error", "timeout", "cancelled", "execution_uncertain"]
    message: str


class ToolResult(BaseModel):
    call_id: str
    data: JsonValue = None
    error: ToolError | None = None

    @model_validator(mode="after")
    def validate_outcome(self) -> "ToolResult":
        if self.error is not None and self.data is not None:
            raise ValueError("failed tool results cannot contain data")
        return self


@dataclass(frozen=True)
class RegisteredTool:
    definition: ToolDefinition
    handler: Callable[..., JsonValue | Awaitable[JsonValue]]
    validator: Draft202012Validator
    is_async: bool
    parallel_safe: bool


class ToolRegistry:
    def __init__(self) -> None:
        self._tools: dict[str, RegisteredTool] = {}

    def register(self, definition: ToolDefinition, handler: Callable, *,
                 is_async: bool = False, parallel_safe: bool = False) -> None:
        if definition.name in self._tools:
            raise ValueError(f"duplicate tool: {definition.name}")
        definition = definition.model_copy(deep=True)
        Draft202012Validator.check_schema(definition.parameters)
        self._tools[definition.name] = RegisteredTool(
            definition, handler, Draft202012Validator(definition.parameters), is_async, parallel_safe
        )

    def get(self, name: str) -> RegisteredTool | None:
        return self._tools.get(name)

    def definitions(self) -> list[ToolDefinition]:
        return [tool.definition.model_copy(deep=True) for tool in self._tools.values()]


def create_default_registry() -> ToolRegistry:
    registry = ToolRegistry()
    registry.register(
        ToolDefinition(name="add", description="Add two bounded integers.", parameters={
            "type": "object", "properties": {
                "a": {"type": "integer", "minimum": -1000000, "maximum": 1000000},
                "b": {"type": "integer", "minimum": -1000000, "maximum": 1000000},
            }, "required": ["a", "b"], "additionalProperties": False,
        }),
        lambda a, b: int(a) + int(b), parallel_safe=True,
    )
    return registry
