"""Deterministic tasks for exercising the Run lifecycle."""
from agent_platform.contracts import ExecutionFailure, ExecutionSuccess, RunError, RunInput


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
