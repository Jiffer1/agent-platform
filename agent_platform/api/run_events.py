"""Independent SSE readers with PostgreSQL terminal reconciliation."""
from collections.abc import AsyncIterator
import json
import re
from uuid import UUID

from anyio import CancelScope
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError, ResponseError
from starlette.concurrency import run_in_threadpool

from agent_platform.config import Settings
from agent_platform.contracts import RunRecord, RunStatus, RunStore
from agent_platform.events import RunEvent, TERMINAL, stream_key


def valid_cursor(value: str) -> bool:
    return bool(re.fullmatch(r"[0-9]{1,20}-[0-9]{1,20}", value)
                and all(int(part) < 2**64 for part in value.split("-")))


def reader_client(settings: Settings) -> Redis:
    return Redis.from_url(settings.redis_url, decode_responses=True, socket_connect_timeout=0.25,
                          socket_timeout=2, retry=Retry(NoBackoff(), 0), retry_on_timeout=False)


def _frame(kind: str, data: str, event_id: str | None = None) -> str:
    prefix = f"id: {event_id}\n" if event_id is not None else ""
    return f"{prefix}event: {kind}\ndata: {data}\n\n"


def _control(kind: str, run_id: UUID, reason: str) -> str:
    return _frame(kind, json.dumps({"type": kind, "run_id": str(run_id), "data": {"reason": reason}}))


def _terminal(record: RunRecord) -> str:
    kind = "run.completed" if record.status == RunStatus.SUCCEEDED else "run.failed"
    event = RunEvent(type=kind, run_id=record.id, attempt=record.attempt,
                     timestamp=record.finished_at, data={"status": record.status.value})
    return _frame(kind, event.model_dump_json())


async def _history_gap(redis: Redis, key: str, cursor: str) -> bool:
    try:
        info = await redis.xinfo_stream(key)
    except ResponseError as error:
        if "no such key" not in str(error).lower():
            raise
        return cursor != "0-0"
    if cursor == "0-0":
        return info["entries-added"] > info["length"]
    return not bool(await redis.xrange(key, min=cursor, max=cursor, count=1))


async def read_events(redis: Redis, settings: Settings, store: RunStore, record: RunRecord,
                      cursor: str) -> AsyncIterator[str]:
    key = stream_key(record.id)
    try:
        gap = await _history_gap(redis, key, cursor)
        missing_reported = gap or (record.status != RunStatus.QUEUED and not await redis.exists(key))
        if missing_reported:
            yield _control("stream.reset", record.id, "history_unavailable")
            cursor = "0-0"
        while True:
            batches = await redis.xread({key: cursor}, count=settings.event_read_batch, block=1000)
            current = await run_in_threadpool(store.get, record.id)
            if current is None:
                return
            if batches:
                # Detect a trim that raced with the blocking read. A reset does
                # not advance Last-Event-ID; the retained events are replayed.
                if (cursor != "0-0" or not missing_reported) and await _history_gap(redis, key, cursor):
                    yield _control("stream.reset", record.id, "history_unavailable")
                missing_reported = False
                for _, entries in batches:
                    for event_id, fields in entries:
                        cursor = event_id
                        try:
                            event = RunEvent.model_validate_json(fields["event"])
                        except (ValueError, KeyError):
                            yield _control("stream.reset", record.id, "invalid_event")
                            continue
                        if event.run_id != record.id or event.attempt > current.attempt:
                            continue
                        if event.type in ("run.completed", "run.failed"):
                            if (current.status not in TERMINAL or current.attempt != event.attempt
                                    or event.data.get("status") != current.status.value):
                                continue
                            yield _frame(event.type, event.model_dump_json(), event_id)
                            return
                        # A stale attempt may finish after a newer attempt was
                        # committed. Its historical text must not replace that output.
                        if event.attempt < current.attempt and event.type.startswith("model."):
                            continue
                        yield _frame(event.type, event.model_dump_json(), event_id)
                continue
            if current.status != RunStatus.QUEUED and not missing_reported and not await redis.exists(key):
                yield _control("stream.reset", record.id, "history_unavailable")
                missing_reported = True
                cursor = "0-0"
            if current.status in TERMINAL:
                yield _terminal(current)
                return
            if cursor != "0-0" and await _history_gap(redis, key, cursor):
                yield _control("stream.reset", record.id, "history_unavailable")
                cursor = "0-0"
            yield ": heartbeat\n\n"
    except RedisError:
        yield _control("stream.unavailable", record.id, "redis_unavailable")
    finally:
        with CancelScope(shield=True):
            await redis.aclose()
