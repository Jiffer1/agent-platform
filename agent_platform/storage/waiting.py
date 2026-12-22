"""Quota wait accounting shares the Run row lock with checkpoint advancement."""
from datetime import timedelta
import json

from pydantic import PositiveInt
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import text

from agent_platform.storage import quota


class WaitSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="AGENT_QUOTA_", env_file=".env", extra="ignore")
    max_block_seconds: PositiveInt = 86400


def pause(conn, rid, required, now):
    result = conn.execute(text("""
        UPDATE checkpoints SET blocked_at=:now, remaining=deadline-:now,
            required=:required, checked_at=NULL
        WHERE run_id=:id AND deadline>:now AND blocked_at IS NULL
    """), dict(id=rid, now=now, required=required))
    if not result.rowcount:
        raise RuntimeError("no execution budget left")
    conn.execute(text("""
        UPDATE runs SET status='blocked', claim_token=NULL, claim_expires_at=NULL,
            error=CAST(:error AS jsonb) WHERE id=:id
    """), dict(id=rid, error=json.dumps(dict(code="quota_exhausted", message="Insufficient token quota"))))


def scan(conn, limit, requeue, record):
    rows = conn.execute(text("""
        SELECT r.id,r.user_id,c.required,c.blocked_at,c.waited
        FROM runs r JOIN checkpoints c ON c.run_id=r.id
        WHERE r.status='blocked' AND c.blocked_at IS NOT NULL
        ORDER BY c.checked_at NULLS FIRST,c.blocked_at LIMIT :limit FOR UPDATE OF r SKIP LOCKED
    """), dict(limit=limit)).mappings().all()
    if not rows:
        return []
    maximum = timedelta(seconds=WaitSettings().max_block_seconds)
    changed = []
    for row in rows:
        rid = row["id"]
        can_resume = quota.affordable(conn, row["user_id"], row["required"])
        now = conn.scalar(text("SELECT clock_timestamp()"))
        total = row["waited"] + (now - row["blocked_at"])
        if total < maximum and not can_resume:
            conn.execute(text("UPDATE checkpoints SET checked_at=:now WHERE run_id=:id"),
                         dict(id=rid, now=now))
            continue
        conn.execute(text("""
            UPDATE checkpoints SET waited=:total, blocked_at=NULL, deadline=:now+remaining,
                remaining=NULL, required=NULL WHERE run_id=:id
        """), dict(id=rid, total=total, now=now))
        if total >= maximum:
            failed = conn.execute(text("""
                UPDATE runs SET status='failed',finished_at=:now,error=CAST(:error AS jsonb)
                WHERE id=:id RETURNING *
            """), dict(id=rid, now=now, error=json.dumps(dict(
                code="quota_wait_timeout", message="Quota wait limit reached")))).mappings().one()
            changed.append(record(failed))
        else:
            changed.append(requeue(conn, rid, now))
    return changed


def settle_pending(conn, rid):
    steps = conn.execute(text("""
        SELECT * FROM steps WHERE run_id=:id AND kind='model' AND status='running'
    """), dict(id=rid)).mappings()
    for step in steps:
        quota.settle(conn, step)
