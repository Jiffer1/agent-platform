"""Create Run and Outbox tables.

Revision ID: 0001
"""
from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        CREATE TABLE runs (
            id UUID NOT NULL,
            input JSONB NOT NULL,
            status VARCHAR(16) NOT NULL,
            created_at TIMESTAMP WITH TIME ZONE NOT NULL,
            started_at TIMESTAMP WITH TIME ZONE,
            finished_at TIMESTAMP WITH TIME ZONE,
            result JSONB,
            error JSONB,
            retry_of_run_id UUID,
            retry_request_id UUID,
            attempt INTEGER DEFAULT 0 NOT NULL,
            claim_token UUID,
            claim_expires_at TIMESTAMP WITH TIME ZONE,
            next_attempt_at TIMESTAMP WITH TIME ZONE,
            PRIMARY KEY (id),
            CONSTRAINT uq_runs_retry_request UNIQUE (retry_of_run_id, retry_request_id),
            CONSTRAINT ck_runs_status CHECK (status IN ('queued','running','retrying','blocked','succeeded','failed')),
            CONSTRAINT ck_runs_attempt CHECK (attempt >= 0),
            CONSTRAINT ck_runs_retry_pair CHECK ((retry_of_run_id IS NULL) = (retry_request_id IS NULL)),
            CONSTRAINT ck_runs_claim_pair CHECK ((claim_token IS NULL) = (claim_expires_at IS NULL)),
            CONSTRAINT ck_runs_running_claim CHECK ((status = 'running') = (claim_token IS NOT NULL)),
            CONSTRAINT ck_runs_retry_schedule CHECK ((status = 'retrying') = (next_attempt_at IS NOT NULL)),
            CONSTRAINT ck_runs_finished CHECK ((status IN ('succeeded','failed')) = (finished_at IS NOT NULL)),
            CONSTRAINT ck_runs_result CHECK (status = 'succeeded' OR result IS NULL),
            CONSTRAINT ck_runs_error CHECK (status NOT IN ('failed','retrying','blocked') OR error IS NOT NULL),
            CONSTRAINT ck_runs_success_error CHECK (status <> 'succeeded' OR error IS NULL),
            FOREIGN KEY(retry_of_run_id) REFERENCES runs (id)
        )
    """)
    op.execute("CREATE INDEX ix_runs_due_retries ON runs (next_attempt_at) WHERE status = 'retrying'")
    op.execute("CREATE INDEX ix_runs_expired_claims ON runs (claim_expires_at) WHERE status = 'running'")
    op.execute("""
        CREATE TABLE outbox (
            id UUID NOT NULL,
            run_id UUID NOT NULL,
            created_at TIMESTAMP WITH TIME ZONE NOT NULL,
            published_at TIMESTAMP WITH TIME ZONE,
            claim_token UUID,
            claim_expires_at TIMESTAMP WITH TIME ZONE,
            PRIMARY KEY (id),
            CONSTRAINT ck_outbox_claim_pair CHECK ((claim_token IS NULL) = (claim_expires_at IS NULL)),
            CONSTRAINT ck_outbox_published_claim CHECK (published_at IS NULL OR claim_token IS NULL),
            FOREIGN KEY(run_id) REFERENCES runs (id)
        )
    """)
    op.execute('CREATE INDEX ix_outbox_pending ON outbox (created_at, id) WHERE published_at IS NULL')


def downgrade():
    op.drop_table("outbox")
    op.drop_table("runs")
