"""Transactional Run and Outbox operations backed by PostgreSQL."""
from datetime import datetime, timedelta
from collections.abc import Callable
from uuid import UUID, uuid4

from sqlalchemy import func, insert, or_, select, update, text
from sqlalchemy.engine import Connection, Engine, RowMapping

from agent_platform.contracts import (
    ExecutionFailure, ExecutionSuccess, OutboxClaim, OutboxEvent, RunClaim,
    RunConflict, RunError, RunInput, RunNotFound, RunRecord, RunStatus,
)
from agent_platform.storage import quota, waiting
from agent_platform.storage.checkpoint import recover
from agent_platform.storage.schema import outbox, runs
from agent_platform.events import safely_notify


def _now(connection: Connection) -> datetime:
    return connection.scalar(select(func.clock_timestamp()))


def _record(row: RowMapping) -> RunRecord:
    return RunRecord.model_validate(dict(row))


def _enqueue(connection: Connection, run_id: UUID, now: datetime) -> None:
    connection.execute(insert(outbox).values(id=uuid4(), run_id=run_id, created_at=now))


def lock_chat(conn, cid, seq):
    version = conn.scalar(text("SELECT version FROM conversations WHERE id=:id FOR UPDATE"), dict(id=cid))
    if version != seq or conn.scalar(select(runs.c.id).where(
            runs.c.conversation_id == cid, runs.c.status.not_in(["succeeded", "failed"]))):
        raise RunConflict("conversation advanced or busy")


def _create_run(connection: Connection, input: RunInput, *,
                user_id: UUID | None = None,
                conversation_id=None, message_no=None,
                retry_of_run_id: UUID | None = None, request_id: UUID | None = None) -> RunRecord:
    if user_id:
        quota.admit(connection, user_id)
    now = _now(connection)
    row = connection.execute(
        insert(runs).values(
            id=uuid4(), user_id=user_id, conversation_id=conversation_id, message_no=message_no, input=input.model_dump(mode="json"), status=RunStatus.QUEUED,
            created_at=now, retry_of_run_id=retry_of_run_id, retry_request_id=request_id,
        ).returning(runs)
    ).mappings().one()
    _enqueue(connection, row["id"], now)
    return _record(row)


def _locked_run(connection: Connection, run_id: UUID) -> RowMapping | None:
    return connection.execute(
        select(runs).where(runs.c.id == run_id).with_for_update()
    ).mappings().one_or_none()


def _require_run(connection: Connection, run_id: UUID) -> RowMapping:
    row = _locked_run(connection, run_id)
    if row is None:
        raise RunNotFound(run_id)
    return row


def _valid_claim(row: RowMapping | None, token: UUID, now: datetime) -> bool:
    return bool(row is not None and row["status"] == RunStatus.RUNNING
                and row["claim_token"] == token and row["claim_expires_at"] > now)


def _positive(value: int, name: str) -> None:
    if value <= 0:
        raise ValueError(f"{name} must be positive")


class PostgresRunStore:
    def __init__(self, engine: Engine, on_status: Callable[[RunRecord], None] | None = None):
        self.engine = engine
        self.on_status = on_status

    def _notify(self, record: RunRecord) -> None:
        if self.on_status is not None:
            safely_notify(self.on_status, record)

    def create(self, input: RunInput, *, user_id: UUID | None = None) -> RunRecord:
        with self.engine.begin() as connection:
            record = _create_run(connection, input, user_id=user_id)
        self._notify(record)
        return record

    def get(self, run_id: UUID, *, user_id: UUID | None = None) -> RunRecord | None:
        with self.engine.connect() as connection:
            row = connection.execute(
                select(runs).where(runs.c.id == run_id,
                                   runs.c.user_id == user_id if user_id else True)
            ).mappings().one_or_none()
            return _record(row) if row is not None else None

    def retry(self, run_id: UUID, request_id: UUID, *, user_id: UUID | None = None) -> RunRecord:
        with self.engine.begin() as connection:
            original = connection.execute(
                select(runs).where(runs.c.id == run_id,
                                   runs.c.user_id == user_id if user_id else True).with_for_update()
            ).mappings().one_or_none()
            if original is None:
                raise RunNotFound(run_id)
            if original["status"] != RunStatus.FAILED:
                raise RunConflict("run is not failed")
            existing = connection.execute(
                select(runs).where(runs.c.retry_of_run_id == run_id,
                                   runs.c.retry_request_id == request_id)
            ).mappings().one_or_none()
            if existing is not None:
                return _record(existing)
            if original["conversation_id"]:
                lock_chat(connection, original["conversation_id"], original["message_no"])
            record = _create_run(connection, RunInput.model_validate(original["input"]),
                                 conversation_id=original["conversation_id"], message_no=original["message_no"],
                                 user_id=original["user_id"], retry_of_run_id=run_id, request_id=request_id)
        self._notify(record)
        return record

    def claim(self, run_id: UUID, lease_seconds: int) -> RunClaim | None:
        _positive(lease_seconds, "lease_seconds")
        with self.engine.begin() as connection:
            row = _locked_run(connection, run_id)
            if row is None or row["status"] != RunStatus.QUEUED:
                return None
            now = _now(connection)
            token, expires_at = uuid4(), now + timedelta(seconds=lease_seconds)
            claimed = connection.execute(
                update(runs).where(runs.c.id == run_id).values(
                    status=RunStatus.RUNNING, attempt=runs.c.attempt + 1,
                    started_at=row["started_at"] or now,
                    claim_token=token, claim_expires_at=expires_at,
                    error=None,
                ).returning(runs)
            ).mappings().one()
            return RunClaim(run=_record(claimed), token=token, expires_at=expires_at)

    def is_claim_active(self, run_id: UUID, token: UUID) -> bool:
        with self.engine.connect() as connection:
            return connection.execute(select(runs.c.id).where(
                runs.c.id == run_id, runs.c.status == RunStatus.RUNNING,
                runs.c.claim_token == token, runs.c.claim_expires_at > func.clock_timestamp(),
            )).scalar_one_or_none() is not None

    def renew(self, run_id: UUID, token: UUID, lease_seconds: int) -> bool:
        _positive(lease_seconds, "lease_seconds")
        with self.engine.begin() as connection:
            row = _locked_run(connection, run_id)
            now = _now(connection)
            if not _valid_claim(row, token, now):
                return False
            connection.execute(update(runs).where(runs.c.id == run_id).values(
                claim_expires_at=max(row["claim_expires_at"], now + timedelta(seconds=lease_seconds)),
            ))
            return True

    def finish(self, run_id: UUID, token: UUID, outcome: ExecutionSuccess | ExecutionFailure,
               *, max_attempts: int, retry_delay_seconds: int) -> bool:
        _positive(max_attempts, "max_attempts")
        _positive(retry_delay_seconds, "retry_delay_seconds")
        with self.engine.begin() as connection:
            row = _locked_run(connection, run_id)
            now = _now(connection)
            if not _valid_claim(row, token, now):
                return False
            if isinstance(outcome, ExecutionFailure):
                waiting.settle_pending(connection, run_id)
            values = {
                "claim_token": None, "claim_expires_at": None,
                "result": None, "error": None, "next_attempt_at": None,
                "finished_at": now,
            }
            if isinstance(outcome, ExecutionSuccess):
                if cid := row["conversation_id"]:
                    seq = connection.scalar(text("""
                        UPDATE conversations SET version=version+1 WHERE id=:id AND version=:seq
                        RETURNING version
                    """), dict(id=cid, seq=row["message_no"]))
                    connection.execute(text("""
                        INSERT INTO messages(conversation_id,seq,role,content,run_id)
                        VALUES (:id,:seq,'assistant',:content,:run)
                    """), dict(id=cid, seq=seq, content=outcome.result["text"], run=run_id))
                values.update(status=RunStatus.SUCCEEDED, result=outcome.result)
            else:
                values.update(status=RunStatus.FAILED, error=outcome.error.model_dump(mode="json"))
                failures = row["attempt"] - row["recovery_count"]
                if outcome.kind == "safe_retry" and row["input"]["task"] == "agent":
                    failures = connection.scalar(text("""
                        SELECT (progress->>'first_failures')::int FROM checkpoints WHERE run_id=:id
                    """), dict(id=run_id)) or failures
                if outcome.kind == "safe_retry" and failures < max_attempts:
                    values.update(status=RunStatus.RETRYING, finished_at=None,
                                  next_attempt_at=now + timedelta(seconds=retry_delay_seconds))
                elif outcome.kind == "blocked":
                    values.update(status=RunStatus.BLOCKED, finished_at=None)
            record = _record(connection.execute(update(runs).where(runs.c.id == run_id).values(
                **values).returning(runs)).mappings().one())
        self._notify(record)
        return True

    def expire_claims(self, limit: int) -> int:
        _positive(limit, "limit")
        with self.engine.begin() as connection:
            expired = connection.execute(
                select(runs.c.id).where(
                    runs.c.status == RunStatus.RUNNING,
                    runs.c.claim_expires_at <= func.clock_timestamp(),
                ).order_by(runs.c.claim_expires_at, runs.c.id).limit(limit).with_for_update(skip_locked=True)
            ).scalars().all()
            restored = []
            now = _now(connection)
            for rid in expired:
                waiting.settle_pending(connection, rid)
                if recover(connection, rid, now):
                    connection.execute(update(runs).where(runs.c.id == rid).values(
                        status=RunStatus.QUEUED, claim_token=None, claim_expires_at=None,
                        recovery_count=runs.c.recovery_count + 1))
                    _enqueue(connection, rid, now)
                    restored.append(rid)
            error = RunError(code="execution_uncertain", message="Execution lease expired")
            records = connection.execute(update(runs).where(runs.c.id.in_(set(expired) - set(restored))).values(
                status=RunStatus.FAILED, finished_at=_now(connection),
                claim_token=None, claim_expires_at=None, error=error.model_dump(mode="json"),
            ).returning(runs)).mappings().all()
        for row in records:
            self._notify(_record(row))
        return len(expired)

    def schedule_retries(self, limit: int) -> int:
        _positive(limit, "limit")
        with self.engine.begin() as connection:
            due = connection.execute(
                select(runs.c.id).where(
                    runs.c.status == RunStatus.RETRYING,
                    runs.c.next_attempt_at <= func.clock_timestamp(),
                ).order_by(runs.c.next_attempt_at, runs.c.id).limit(limit).with_for_update(skip_locked=True)
            ).scalars().all()
            now = _now(connection)
            records = [self._requeue(connection, run_id, now) for run_id in due]
            records.extend(waiting.scan(connection, limit, self._requeue, _record))
        for record in records:
            self._notify(record)
        return len(records)

    def resume(self, run_id: UUID) -> RunRecord:
        with self.engine.begin() as connection:
            row = _require_run(connection, run_id)
            if row["status"] != RunStatus.BLOCKED or row["error"]["code"] == "quota_exhausted":
                raise RunConflict("run is not blocked")
            record = self._requeue(connection, run_id, _now(connection))
        self._notify(record)
        return record

    @staticmethod
    def _requeue(connection: Connection, run_id: UUID, now: datetime) -> RunRecord:
        row = connection.execute(update(runs).where(runs.c.id == run_id).values(
            status=RunStatus.QUEUED, next_attempt_at=None, error=None,
        ).returning(runs)).mappings().one()
        _enqueue(connection, run_id, now)
        return _record(row)

    def fail_waiting(self, run_id: UUID, error: RunError) -> RunRecord:
        with self.engine.begin() as connection:
            row = _require_run(connection, run_id)
            if row["status"] not in (RunStatus.RETRYING, RunStatus.BLOCKED):
                raise RunConflict("run is not waiting")
            failed = connection.execute(update(runs).where(runs.c.id == run_id).values(
                status=RunStatus.FAILED, finished_at=_now(connection),
                next_attempt_at=None, error=error.model_dump(mode="json"),
            ).returning(runs)).mappings().one()
            record = _record(failed)
        self._notify(record)
        return record


class PostgresOutboxStore:
    def __init__(self, engine: Engine):
        self.engine = engine

    def claim_pending(self, limit: int, lease_seconds: int) -> list[OutboxClaim]:
        _positive(limit, "limit")
        _positive(lease_seconds, "lease_seconds")
        with self.engine.begin() as connection:
            events = connection.execute(select(outbox).where(
                outbox.c.published_at.is_(None),
                or_(outbox.c.claim_token.is_(None), outbox.c.claim_expires_at <= func.clock_timestamp()),
            ).order_by(outbox.c.created_at, outbox.c.id).limit(limit).with_for_update(
                skip_locked=True
            )).mappings().all()
            expires_at = _now(connection) + timedelta(seconds=lease_seconds)
            claims = []
            for event in events:
                token = uuid4()
                connection.execute(update(outbox).where(outbox.c.id == event["id"]).values(
                    claim_token=token, claim_expires_at=expires_at,
                ))
                claims.append(OutboxClaim(event=OutboxEvent.model_validate(dict(event)),
                                          token=token, expires_at=expires_at))
            return claims

    def mark_published(self, event_id: UUID, token: UUID) -> bool:
        return self._finish(event_id, token, published=True)

    def release(self, event_id: UUID, token: UUID) -> bool:
        return self._finish(event_id, token, published=False)

    def _finish(self, event_id: UUID, token: UUID, *, published: bool) -> bool:
        with self.engine.begin() as connection:
            row = connection.execute(select(outbox).where(
                outbox.c.id == event_id
            ).with_for_update()).mappings().one_or_none()
            now = _now(connection)
            if (row is None or row["published_at"] is not None
                    or row["claim_token"] != token or row["claim_expires_at"] <= now):
                return False
            connection.execute(update(outbox).where(outbox.c.id == event_id).values(
                published_at=now if published else None, claim_token=None, claim_expires_at=None,
            ))
            return True
