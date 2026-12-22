"""Execute independent tool calls within one Run's concurrency budget."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from functools import partial
import math
from time import monotonic

from pydantic import JsonValue, TypeAdapter

from agent_platform.tools.registry import ToolCall, ToolError, ToolRegistry, ToolResult


_json_value = TypeAdapter(JsonValue)


def _failure(call: ToolCall, code: str, message: str) -> ToolResult:
    return ToolResult(call_id=call.id, error=ToolError(code=code, message=message))


class ToolExecutor:
    def __init__(self, registry: ToolRegistry, *, max_concurrency: int = 4,
                 timeout_seconds: float = 10.0) -> None:
        if max_concurrency < 1 or not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise ValueError("concurrency and timeout must be positive")
        self.registry = registry
        self.max_concurrency = max_concurrency
        self.timeout_seconds = timeout_seconds

    async def _execute_one(self, call: ToolCall, pool: ThreadPoolExecutor) -> ToolResult:
        tool = self.registry.get(call.name)
        if tool is None:
            return _failure(call, "unknown_tool", "Tool is not registered")
        try:
            if not tool.validator.is_valid(call.arguments):
                return _failure(call, "invalid_arguments", "Arguments do not match tool schema")
            if tool.is_async:
                deadline = asyncio.timeout(self.timeout_seconds)
                try:
                    async with deadline:
                        data = await asyncio.create_task(tool.handler(**call.arguments))
                except TimeoutError:
                    if not deadline.expired():
                        raise
                if deadline.expired():
                    return _failure(call, "timeout", "Async tool exceeded its deadline")
            else:
                future = asyncio.get_running_loop().run_in_executor(
                    pool, partial(tool.handler, **call.arguments)
                )
                try:
                    done, _ = await asyncio.wait({future}, timeout=self.timeout_seconds)
                    if not done:
                        # A running thread cannot be interrupted. Keep its slot and
                        # wait for exit before allowing any subsequent tool to run.
                        try:
                            await asyncio.shield(future)
                        except Exception:
                            pass
                        return _failure(call, "execution_uncertain", "Sync tool exceeded its deadline")
                    data = future.result()
                except asyncio.CancelledError:
                    try:
                        await asyncio.shield(future)
                    except Exception:
                        pass
                    raise
            return ToolResult(call_id=call.id, data=_json_value.validate_python(data))
        except asyncio.CancelledError:
            if asyncio.current_task().cancelling():
                raise
            return _failure(call, "cancelled", "Tool cancelled its execution")
        except Exception:
            return _failure(call, "execution_error", "Tool execution failed")

    async def execute_batch(self, calls: list[ToolCall], *, journal=None, number=1, deadline: float | None = None) -> list[ToolResult]:
        """One batch per Run at a time; consecutive parallel-safe calls may overlap."""
        if len({call.id for call in calls}) != len(calls):
            raise ValueError("tool call IDs must be unique within a batch")
        results: list[ToolResult] = []
        semaphore = asyncio.Semaphore(self.max_concurrency)
        with ThreadPoolExecutor(max_workers=self.max_concurrency) as pool:
            async def execute_limited(call: ToolCall) -> ToolResult:
                async with semaphore:
                    if deadline is not None and monotonic() >= deadline:
                        return _failure(call, "timeout", "Run time budget exhausted")
                    if journal:
                        step = await asyncio.to_thread(journal.start, number, call, call.name)
                    result = await self._execute_one(call, pool)
                    if journal:
                        await asyncio.to_thread(journal.finish, step, result.model_dump(mode="json"),
                                                result.error.model_dump() if result.error else None)
                    return result

            parallel_calls: list[ToolCall] = []

            async def flush_parallel() -> None:
                if parallel_calls:
                    async with asyncio.TaskGroup() as group:
                        tasks = [group.create_task(execute_limited(call)) for call in parallel_calls]
                    results.extend(task.result() for task in tasks)
                    parallel_calls.clear()

            for call in calls:
                tool = self.registry.get(call.name)
                if tool is not None and tool.parallel_safe:
                    parallel_calls.append(call)
                else:
                    await flush_parallel()
                    results.append(await execute_limited(call))
            await flush_parallel()
        return results

    def execute_batch_sync(self, calls: list[ToolCall], *, journal=None, number=1, deadline: float | None = None) -> list[ToolResult]:
        """Entry point for synchronous callers without an active event loop."""
        return asyncio.run(self.execute_batch(calls, deadline=deadline, journal=journal, number=number))
