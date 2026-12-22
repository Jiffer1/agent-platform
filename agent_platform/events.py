"""Best-effort per-Run events, separate from the durable execution queue."""
from collections.abc import Callable
from datetime import datetime, timezone
import logging
from time import monotonic
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, Field, JsonValue
from redis import Redis
from redis.backoff import NoBackoff
from redis.exceptions import RedisError
from redis.retry import Retry

from agent_platform.config import Settings
from agent_platform.contracts import RunClaim, RunRecord, RunStatus, RunStore

logger = logging.getLogger(__name__)
EventType = Literal["run.recovered", "run.status_changed", "model.text_delta", "model.completed", "model.retrying",
                    "tool.requested", "tool.completed", "tool.failed", "run.completed", "run.failed"]
EventSink = Callable[[EventType, dict[str, JsonValue]], None]
TERMINAL = frozenset({RunStatus.SUCCEEDED, RunStatus.FAILED})


class RunEvent(BaseModel):
    type: EventType
    run_id: UUID
    attempt: int = Field(ge=0)
    timestamp: AwareDatetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    data: dict[str, JsonValue]


def stream_key(run_id: UUID) -> str:
    return f"agent:run:{run_id}:events"


def event_client(settings: Settings, *, read: bool = False) -> Redis:
    return Redis.from_url(settings.redis_url, decode_responses=True,
                          socket_connect_timeout=0.25, socket_timeout=2 if read else 0.25,
                          retry=Retry(NoBackoff(), 0), retry_on_timeout=False)


def safely_notify(callback: Callable, *args) -> None:
    try:
        callback(*args)
    except Exception:
        logger.warning("Run event delivery unavailable")


# The latest retained entry is also a monotonic attempt/phase fence. An older
# publisher cannot append after a newer attempt or committed terminal event.
_APPEND = """
local last = redis.call('XREVRANGE', KEYS[1], '+', '-', 'COUNT', 1)
if #last > 0 then
    local fields = last[1][2]
    local attempt, phase = -1, -1
    for i = 1, #fields, 2 do
        if fields[i] == 'attempt' then attempt = tonumber(fields[i+1]) end
        if fields[i] == 'phase' then phase = tonumber(fields[i+1]) end
    end
    local next_attempt, next_phase = tonumber(ARGV[1]), tonumber(ARGV[2])
    if attempt > next_attempt or (attempt == next_attempt and
        (phase > next_phase or (phase == 4 and next_phase == 4))) then return false end
end
local id = redis.call('XADD', KEYS[1], 'MAXLEN', '=', ARGV[3], '*',
    'attempt', ARGV[1], 'phase', ARGV[2], 'event', ARGV[4])
if ARGV[5] ~= '' then redis.call('PEXPIREAT', KEYS[1], ARGV[5]) end
return id
"""


class RunEventPublisher:
    def __init__(self, redis: Redis, settings: Settings):
        self.redis = redis
        self.settings = settings
        self._scan_cursor = 0
        self._retry_after = 0.0

    def _expiry(self, record: RunRecord) -> int:
        return int(record.finished_at.timestamp() * 1000) + self.settings.event_retention_seconds * 1000

    def _append(self, event: RunEvent, phase: int, expiry: int | None = None) -> None:
        if monotonic() < self._retry_after:
            return
        try:
            self.redis.eval(_APPEND, 1, stream_key(event.run_id), event.attempt, phase,
                            self.settings.event_max_length, event.model_dump_json(), expiry or "")
        except RedisError:
            # Avoid paying a socket timeout for every model token during an outage.
            self._retry_after = monotonic() + 1
            raise

    def status(self, record: RunRecord) -> None:
        phase = {RunStatus.QUEUED: 3, RunStatus.RUNNING: 1, RunStatus.RETRYING: 2,
                 RunStatus.BLOCKED: 2, RunStatus.SUCCEEDED: 4, RunStatus.FAILED: 4}[record.status]
        kind = {RunStatus.SUCCEEDED: "run.completed", RunStatus.FAILED: "run.failed"}.get(
            record.status, "run.status_changed")
        expiry = self._expiry(record) if record.status in TERMINAL else None
        event = RunEvent(type=kind, run_id=record.id, attempt=record.attempt,
                         data={"status": record.status.value})
        safely_notify(self._append, event, phase, expiry)

    def scope(self, claim: RunClaim, store: RunStore) -> EventSink:
        def publish(kind: EventType, data: dict[str, JsonValue]) -> None:
            def deliver() -> None:
                if monotonic() < self._retry_after:
                    return
                # A stale execution may continue locally after losing its lease.
                if not store.is_claim_active(claim.run.id, claim.token):
                    return
                self._append(RunEvent(type=kind, run_id=claim.run.id,
                                      attempt=claim.run.attempt, data=data), 1)
            safely_notify(deliver)
        return publish

    def reconcile_retention(self, store: RunStore) -> None:
        """Scan only existing event streams; repair missing TTLs after an outage."""
        def repair() -> None:
            cursor, keys = self.redis.scan(self._scan_cursor, match="agent:run:*:events", count=20)
            for key in keys:
                try:
                    run_id = UUID(key.split(":")[2])
                except ValueError:
                    continue
                record = store.get(run_id)
                if record is not None and record.status in TERMINAL:
                    self.redis.pexpireat(key, self._expiry(record))
            self._scan_cursor = cursor
        safely_notify(repair)
