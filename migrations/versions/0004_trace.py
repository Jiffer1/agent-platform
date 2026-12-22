"""Durable execution facts."""
from alembic import op

revision = "0004_trace"
down_revision = "0003_chat"


def upgrade():
    op.execute("""
        CREATE TABLE steps (
            id uuid PRIMARY KEY, run_id uuid NOT NULL REFERENCES runs, seq integer NOT NULL,
            attempt integer NOT NULL, round integer NOT NULL, request_no integer,
            kind varchar NOT NULL CHECK (kind IN ('model','tool')),
            call_id varchar, name varchar NOT NULL, provider varchar,
            started_at timestamptz NOT NULL DEFAULT clock_timestamp(), finished_at timestamptz,
            status varchar NOT NULL CHECK (status IN ('running','succeeded','failed')),
            request jsonb NOT NULL, result jsonb, error jsonb, usage jsonb,
            UNIQUE(run_id,seq), CHECK ((status='running')=(finished_at IS NULL))
        )
    """)


def downgrade():
    op.drop_table("steps")
