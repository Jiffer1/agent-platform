import asyncio
import threading
import time

import pytest

from agent_platform.tools import ToolCall, ToolDefinition, ToolExecutor, ToolRegistry, create_default_registry


def call(id, name="tool", **arguments):
    return ToolCall(id=id, name=name, arguments=arguments)


def register(registry, name, handler, *, is_async=False, parallel_safe=False):
    registry.register(ToolDefinition(name=name, description=name, parameters={"type": "object"}),
                      handler, is_async=is_async, parallel_safe=parallel_safe)


def test_registry_validation_and_error_isolation():
    registry = create_default_registry()
    def fail():
        raise RuntimeError("sensitive detail")
    register(registry, "fail", fail)
    results = ToolExecutor(registry).execute_batch_sync([
        call("a", "add", a=2, b=3), call("b", "add", a=True, b=3),
        call("c", "missing"), call("d", "fail"), call("e", "add", a=8, b=2),
    ])
    assert [r.call_id for r in results] == list("abcde")
    assert [r.error.code if r.error else r.data for r in results] == [
        5, "invalid_arguments", "unknown_tool", "execution_error", 10,
    ]
    assert "sensitive" not in results[3].model_dump_json()
    assert registry.definitions()[0].name == "add"
    with pytest.raises(ValueError, match="duplicate"):
        register(registry, "fail", fail)
    with pytest.raises(ValueError, match="unique"):
        ToolExecutor(registry).execute_batch_sync([call("x"), call("x")])


def test_async_overlap_limit_and_order():
    async def scenario():
        registry = ToolRegistry()
        active = peak = 0
        both_started = asyncio.Event()
        release_first = asyncio.Event()
        completed = []
        async def handler(index):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            if active == 2:
                both_started.set()
            await both_started.wait()
            if index == 0:
                await release_first.wait()
            completed.append(index)
            release_first.set()
            active -= 1
            return index
        register(registry, "tool", handler, is_async=True, parallel_safe=True)
        results = await ToolExecutor(registry, max_concurrency=2).execute_batch([
            call(str(i), index=i) for i in range(6)
        ])
        assert peak == 2
        assert completed[0] == 1
        assert [r.data for r in results] == list(range(6))
        assert [r.call_id for r in results] == list(map(str, range(6)))
    asyncio.run(scenario())


def test_mixed_tools_and_sequential_barrier():
    registry = ToolRegistry()
    sync_started = threading.Event()
    async_finished = threading.Event()
    log = []
    def sync_tool():
        sync_started.set()
        assert async_finished.wait(2)
        log.append("sync")
        return 1
    async def async_tool():
        while not sync_started.is_set():
            await asyncio.sleep(0.001)
        log.append("async")
        async_finished.set()
        return 2
    def barrier():
        assert set(log) == {"sync", "async"}
        log.append("barrier")
        return 3
    async def after():
        assert log[-1] == "barrier"
        return 4
    register(registry, "sync", sync_tool, parallel_safe=True)
    register(registry, "async", async_tool, is_async=True, parallel_safe=True)
    register(registry, "barrier", barrier)
    register(registry, "after", after, is_async=True, parallel_safe=True)
    results = ToolExecutor(registry, max_concurrency=2, timeout_seconds=3).execute_batch_sync([
        call("a", "sync"), call("b", "async"), call("c", "barrier"), call("d", "after"),
    ])
    assert [r.data for r in results] == [1, 2, 3, 4]


def test_timeout_cancellation_and_cleanup():
    registry = ToolRegistry()
    stopped = threading.Event()
    async_cleaned = False
    def slow_sync():
        time.sleep(0.07)
        stopped.set()
        return 1
    async def slow_async():
        nonlocal async_cleaned
        try:
            await asyncio.sleep(10)
        finally:
            async_cleaned = True
    async def cancelled():
        raise asyncio.CancelledError
    def after():
        assert stopped.is_set() and async_cleaned
        return 5
    register(registry, "sync", slow_sync, parallel_safe=True)
    register(registry, "async", slow_async, is_async=True, parallel_safe=True)
    register(registry, "cancelled", cancelled, is_async=True, parallel_safe=True)
    register(registry, "after", after)
    results = ToolExecutor(registry, timeout_seconds=0.02).execute_batch_sync([
        call("a", "sync"), call("b", "async"), call("c", "cancelled"), call("d", "after"),
    ])
    assert [r.error.code for r in results[:3]] == ["execution_uncertain", "timeout", "cancelled"]
    assert results[3].data == 5


def test_external_cancellation_drains_running_thread():
    async def scenario():
        registry = ToolRegistry()
        started = threading.Event()
        stopped = threading.Event()
        def slow():
            started.set()
            time.sleep(0.05)
            stopped.set()
        register(registry, "tool", slow, parallel_safe=True)
        task = asyncio.create_task(ToolExecutor(registry).execute_batch([call("a")]))
        while not started.is_set():
            await asyncio.sleep(0.001)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert stopped.is_set()
    asyncio.run(scenario())
