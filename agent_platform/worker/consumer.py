"""Redis Streams consumer and PostgreSQL-backed execution lifecycle."""
import logging
from threading import Event, Thread
from time import monotonic
from uuid import UUID

from redis import Redis
from redis.exceptions import RedisError, ResponseError
from sqlalchemy.exc import SQLAlchemyError

from agent_platform.config import Settings
from agent_platform.contracts import (
    ExecutionFailure, RunClaim, RunError, RunStore, TaskExecutor,
)
from agent_platform.events import RunEventPublisher, safely_notify
from agent_platform.worker.executor import RunExecutor
from agent_platform.storage.trace import Journal

logger = logging.getLogger(__name__)


class Worker:
    def __init__(self, store: RunStore, redis: Redis, executor: TaskExecutor,
                 settings: Settings, consumer_name: str, events: RunEventPublisher | None = None):
        self.store = store
        self.redis = redis
        self.executor = executor
        self.settings = settings
        self.consumer_name = consumer_name
        self.events = events
        self._next_retention_scan = 0.0
        self._reclaim_cursor = "0-0"

    def ensure_group(self) -> None:
        try:
            self.redis.xgroup_create(
                self.settings.redis_stream, self.settings.redis_consumer_group,
                id="0", mkstream=True,
            )
        except ResponseError as error:
            if not str(error).startswith("BUSYGROUP"):
                raise

    def sweep(self, limit: int = 100) -> None:
        """Recover expired database claims independently of Redis messages."""
        self.store.expire_claims(limit)
        self.store.schedule_retries(limit)
        if self.events is not None and monotonic() >= self._next_retention_scan:
            self.events.reconcile_retention(self.store)
            self._next_retention_scan = monotonic() + 5

    def poll_once(self, block_ms: int = 1000) -> None:
        self.sweep()
        self.ensure_group()
        stream = self.settings.redis_stream
        group = self.settings.redis_consumer_group
        reclaimed = self.redis.xautoclaim(
            stream, group, self.consumer_name,
            min_idle_time=self.settings.lease_seconds * 1000,
            start_id=self._reclaim_cursor, count=1,
        )
        self._reclaim_cursor = reclaimed[0]
        if reclaimed[1]:
            message_id, fields = reclaimed[1][0]
            self.process_message(message_id, fields)
            return
        batches = self.redis.xreadgroup(
            group, self.consumer_name, {stream: ">"}, count=1, block=block_ms,
        )
        for _, messages in batches:
            for message_id, fields in messages:
                self.process_message(message_id, fields)

    def process_message(self, message_id, fields: dict) -> None:
        """Acknowledge only invalid/duplicate messages or durable completion."""
        try:
            run_id = self._uuid_field(fields, "run_id")
            self._uuid_field(fields, "event_id")
        except (ValueError, KeyError, TypeError):
            logger.warning("Acknowledging invalid Run message")
            self._ack(message_id)
            return

        claim = self.store.claim(run_id, self.settings.lease_seconds)
        if claim is None:
            self._ack(message_id)
            return

        finished = Event()
        heartbeat = Thread(target=self._heartbeat, args=(claim, finished), daemon=True)
        heartbeat.start()
        try:
            # Start lease renewal before any best-effort network operation.
            if self.events is not None:
                safely_notify(self.events.status, claim.run)
                if claim.run.recovery_count:
                    safely_notify(self.events.scope(claim, self.store), "run.recovered",
                                  {"recovery_count": claim.run.recovery_count})
            try:
                if isinstance(self.executor, RunExecutor):
                    outcome = self.executor.execute(claim.run.input, claim.run.attempt,
                                                    journal=Journal(self.store.engine, claim) if claim.run.input.task == 'agent' else None,
                                                    publish=self.events.scope(claim, self.store) if self.events else None)
                else:
                    outcome = self.executor.execute(claim.run.input, claim.run.attempt)
            except Exception:
                # An unclassified executor failure may have caused external side effects.
                outcome = ExecutionFailure(
                    kind="failure",
                    error=RunError(code="execution_uncertain", message="Execution result is unknown"),
                )
                logger.warning("Task execution failed unexpectedly")
            if (isinstance(outcome, ExecutionFailure) and outcome.kind == "blocked"
                    and outcome.error.code == "quota_exhausted"):
                # The checkpoint and blocked Run already committed during admission.
                if self.events:
                    safely_notify(self.events.status, self.store.get(run_id))
                self._ack(message_id)
            elif self.store.finish(
                run_id, claim.token, outcome,
                max_attempts=self.settings.max_attempts,
                retry_delay_seconds=self.settings.retry_delay_seconds,
            ):
                self._ack(message_id)
        finally:
            finished.set()
            heartbeat.join()

    def _heartbeat(self, claim: RunClaim, finished: Event) -> None:
        while not finished.wait(self.settings.lease_seconds / 3):
            try:
                if not self.store.renew(claim.run.id, claim.token, self.settings.lease_seconds):
                    return
            except SQLAlchemyError:
                # Keep attempting renewal; the database rejects stale tokens after expiry.
                logger.warning("Could not renew execution lease")

    def _ack(self, message_id) -> None:
        self.redis.xack(
            self.settings.redis_stream, self.settings.redis_consumer_group, message_id,
        )

    @staticmethod
    def _uuid_field(fields: dict, key: str) -> UUID:
        value = fields[key] if key in fields else fields[key.encode()]
        if isinstance(value, bytes):
            value = value.decode("ascii")
        return UUID(value)

    def run_forever(self, stop: Event) -> None:
        while not stop.is_set():
            try:
                self.poll_once()
            except (SQLAlchemyError, RedisError):
                logger.warning("Worker storage or Redis temporarily unavailable")
                stop.wait(1)
