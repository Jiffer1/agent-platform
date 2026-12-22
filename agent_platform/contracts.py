"""Shared domain and persistence interfaces for the MVP."""
from enum import StrEnum
from typing import Literal, Protocol
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, JsonValue, Field, model_validator

from agent_platform.models import ModelMessage


class RunStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    RETRYING = "retrying"
    BLOCKED = "blocked"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


TRANSITIONS = {
    RunStatus.QUEUED: frozenset({RunStatus.RUNNING}),
    RunStatus.RUNNING: frozenset({
        RunStatus.QUEUED, RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.RETRYING, RunStatus.BLOCKED
    }),
    RunStatus.RETRYING: frozenset({RunStatus.QUEUED, RunStatus.FAILED}),
    RunStatus.BLOCKED: frozenset({RunStatus.QUEUED, RunStatus.FAILED}),
    RunStatus.SUCCEEDED: frozenset(),
    RunStatus.FAILED: frozenset(),
}


def can_transition(current: RunStatus, target: RunStatus) -> bool:
    return target in TRANSITIONS[current]


class AgentRunPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    messages: list[ModelMessage] = Field(min_length=1)


class RunInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task: Literal["echo", "fail", "retry", "block", "agent"]
    payload: dict[str, JsonValue] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_agent_payload(self) -> "RunInput":
        if self.task == "agent":
            AgentRunPayload.model_validate(self.payload)
        return self


class RunError(BaseModel):
    code: str = Field(min_length=1, max_length=64)
    message: str = Field(min_length=1, max_length=500)


class RunAccepted(BaseModel):
    id: UUID
    status: Literal[RunStatus.QUEUED] = RunStatus.QUEUED


class RunRecord(BaseModel):
    recovery_count: int = 0
    conversation_id: UUID | None = None
    message_no: int | None = None
    user_id: UUID | None = None
    id: UUID
    input: RunInput
    status: RunStatus
    created_at: AwareDatetime
    started_at: AwareDatetime | None = None
    finished_at: AwareDatetime | None = None
    result: JsonValue = None
    error: RunError | None = None
    retry_of_run_id: UUID | None = None
    attempt: int = Field(default=0, ge=0)


class RunClaim(BaseModel):
    run: RunRecord
    token: UUID
    expires_at: AwareDatetime


class ExecutionSuccess(BaseModel):
    kind: Literal["success"] = "success"
    result: JsonValue


class ExecutionFailure(BaseModel):
    kind: Literal["failure", "safe_retry", "blocked"]
    error: RunError


class TaskExecutor(Protocol):
    def execute(self, input: RunInput, attempt: int) -> ExecutionSuccess | ExecutionFailure: ...


class RunNotFound(Exception):
    pass


class RunConflict(Exception):
    pass


class OutboxEvent(BaseModel):
    id: UUID
    run_id: UUID
    created_at: AwareDatetime


class OutboxClaim(BaseModel):
    event: OutboxEvent
    token: UUID
    expires_at: AwareDatetime


class RunStore(Protocol):
    """Mutations are atomic. Stale claims and invalid transitions cannot write."""

    def create(self, input: RunInput, *, user_id: UUID | None = None) -> RunRecord: ...
    def get(self, run_id: UUID, *, user_id: UUID | None = None) -> RunRecord | None: ...
    def retry(self, run_id: UUID, request_id: UUID, *, user_id: UUID | None = None) -> RunRecord: ...
    def claim(self, run_id: UUID, lease_seconds: int) -> RunClaim | None: ...
    def is_claim_active(self, run_id: UUID, token: UUID) -> bool: ...
    def renew(self, run_id: UUID, token: UUID, lease_seconds: int) -> bool: ...
    def finish(
        self, run_id: UUID, token: UUID, outcome: ExecutionSuccess | ExecutionFailure,
        *, max_attempts: int, retry_delay_seconds: int,
    ) -> bool: ...
    def expire_claims(self, limit: int) -> int: ...
    def schedule_retries(self, limit: int) -> int: ...
    def resume(self, run_id: UUID) -> RunRecord: ...
    def fail_waiting(self, run_id: UUID, error: RunError) -> RunRecord: ...


class OutboxStore(Protocol):
    def claim_pending(self, limit: int, lease_seconds: int) -> list[OutboxClaim]: ...
    def mark_published(self, event_id: UUID, token: UUID) -> bool: ...
    def release(self, event_id: UUID, token: UUID) -> bool: ...
