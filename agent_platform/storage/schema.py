"""PostgreSQL table definitions used by the shared storage implementation."""
from sqlalchemy import (
    Boolean, CheckConstraint, Column, DateTime, ForeignKey, Index, Integer, MetaData,
    Table, UniqueConstraint, Uuid, text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.types import String

metadata = MetaData()

users = Table(
    "users", metadata,
    Column("id", Uuid, primary_key=True),
    Column("username", String(64), unique=True, nullable=False),
    Column("password_hash", String, nullable=False),
    Column("role", String(8), nullable=False),
    Column("active", Boolean, nullable=False, server_default=text("true")),
    CheckConstraint("role IN ('user','admin')", name="ck_users_role"),
)

sessions = Table(
    "sessions", metadata,
    Column("digest", String(64), primary_key=True),
    Column("user_id", Uuid, ForeignKey("users.id"), nullable=False, index=True),
    Column("expires_at", DateTime(timezone=True), nullable=False, index=True),
)

auth_limits = Table(
    "auth_limits", metadata,
    Column("bucket", String, primary_key=True),
    Column("hits", Integer, nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False, index=True),
)

runs = Table(
    "runs", metadata,
    Column("id", Uuid, primary_key=True),
    Column("user_id", Uuid, ForeignKey("users.id"), index=True),
    Column("conversation_id", Uuid),
    Column("message_no", Integer),
    Column("input", JSONB, nullable=False),
    Column("status", String(16), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("started_at", DateTime(timezone=True)),
    Column("finished_at", DateTime(timezone=True)),
    Column("result", JSONB(none_as_null=True)),
    Column("error", JSONB(none_as_null=True)),
    Column("retry_of_run_id", Uuid, ForeignKey("runs.id")),
    Column("retry_request_id", Uuid),
    Column("recovery_count", Integer, nullable=False, server_default=text("0")),
    Column("attempt", Integer, nullable=False, server_default=text("0")),
    Column("claim_token", Uuid),
    Column("claim_expires_at", DateTime(timezone=True)),
    Column("next_attempt_at", DateTime(timezone=True)),
    UniqueConstraint("retry_of_run_id", "retry_request_id", name="uq_runs_retry_request"),
    CheckConstraint("status IN ('queued','running','retrying','blocked','succeeded','failed')",
                    name="ck_runs_status"),
    CheckConstraint("attempt >= 0", name="ck_runs_attempt"),
    CheckConstraint("(retry_of_run_id IS NULL) = (retry_request_id IS NULL)",
                    name="ck_runs_retry_pair"),
    CheckConstraint("(claim_token IS NULL) = (claim_expires_at IS NULL)",
                    name="ck_runs_claim_pair"),
    CheckConstraint("(status = 'running') = (claim_token IS NOT NULL)",
                    name="ck_runs_running_claim"),
    CheckConstraint("(status = 'retrying') = (next_attempt_at IS NOT NULL)",
                    name="ck_runs_retry_schedule"),
    CheckConstraint("(status IN ('succeeded','failed')) = (finished_at IS NOT NULL)",
                    name="ck_runs_finished"),
    CheckConstraint("status = 'succeeded' OR result IS NULL", name="ck_runs_result"),
    CheckConstraint("status NOT IN ('failed','retrying','blocked') OR error IS NOT NULL",
                    name="ck_runs_error"),
    CheckConstraint("status <> 'succeeded' OR error IS NULL", name="ck_runs_success_error"),
)

Index("ix_runs_expired_claims", runs.c.claim_expires_at,
      postgresql_where=runs.c.status == "running")
Index("ix_runs_due_retries", runs.c.next_attempt_at,
      postgresql_where=runs.c.status == "retrying")

outbox = Table(
    "outbox", metadata,
    Column("id", Uuid, primary_key=True),
    Column("run_id", Uuid, ForeignKey("runs.id"), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("published_at", DateTime(timezone=True)),
    Column("claim_token", Uuid),
    Column("claim_expires_at", DateTime(timezone=True)),
    CheckConstraint("(claim_token IS NULL) = (claim_expires_at IS NULL)",
                    name="ck_outbox_claim_pair"),
    CheckConstraint("published_at IS NULL OR claim_token IS NULL",
                    name="ck_outbox_published_claim"),
)

Index("ix_outbox_pending", outbox.c.created_at, outbox.c.id,
      postgresql_where=outbox.c.published_at.is_(None))
