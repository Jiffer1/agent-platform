"""Task dispatch and deterministic tasks for exercising the Run lifecycle."""
from agent_platform.agent import AgentRuntime
from agent_platform.contracts import ExecutionFailure, ExecutionSuccess, RunError, RunInput
from agent_platform.events import EventSink
from agent_platform.models import ModelRequest


class DeterministicExecutor:
    def execute(self, input: RunInput, attempt: int) -> ExecutionSuccess | ExecutionFailure:
        if input.task == "fail":
            return ExecutionFailure(
                kind="failure", error=RunError(code="task_failed", message="Deterministic task failed")
            )
        if input.task == "retry" and attempt == 1:
            return ExecutionFailure(
                kind="safe_retry",
                error=RunError(code="temporary_failure", message="Temporary failure before execution"),
            )
        if input.task == "block" and attempt == 1:
            return ExecutionFailure(
                kind="blocked",
                error=RunError(code="external_condition", message="Waiting for external condition"),
            )
        return ExecutionSuccess(result=input.payload)


class RunExecutor:
    def __init__(self, runtime: AgentRuntime):
        self.runtime = runtime
        self.deterministic = DeterministicExecutor()

    def execute(self, input: RunInput, attempt: int, *, journal=None, publish: EventSink | None = None) -> ExecutionSuccess | ExecutionFailure:
        if input.task == "agent":
            return self.runtime.run(ModelRequest.model_validate(input.payload, extra="forbid"), publish=publish, journal=journal)
        return self.deterministic.execute(input, attempt)
