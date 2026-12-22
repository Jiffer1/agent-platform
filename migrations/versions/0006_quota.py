from alembic import op

revision = "0006_quota"
down_revision = "0005_checkpoint"


def upgrade():
    op.execute("""
ALTER TABLE checkpoints ADD COLUMN blocked_at timestamptz, ADD COLUMN checked_at timestamptz,
    ADD COLUMN remaining interval, ADD COLUMN required bigint,
    ADD COLUMN waited interval NOT NULL DEFAULT interval '0';
CREATE TABLE user_quotas (
    user_id uuid PRIMARY KEY REFERENCES users(id),
    tokens bigint NOT NULL CHECK (tokens >= 0),
    period text NOT NULL CHECK (period IN ('daily','monthly','fixed')),
    max_active integer NOT NULL CHECK (max_active >= 0)
);
CREATE TABLE usage_ledger (
    step_id uuid PRIMARY KEY REFERENCES steps(id) DEFERRABLE INITIALLY DEFERRED,
    user_id uuid REFERENCES users(id),
    reserved_at timestamptz NOT NULL,
    period text NOT NULL,
    period_start timestamptz,
    period_end timestamptz,
    model text NOT NULL,
    price_version text NOT NULL,
    input_price numeric NOT NULL,
    output_price numeric NOT NULL,
    input_estimate bigint NOT NULL,
    reserved bigint NOT NULL CHECK (reserved > 0),
    source text NOT NULL CHECK (source IN ('reserved','actual','estimated','released','corrected')),
    basis text NOT NULL,
    input_tokens bigint CHECK (input_tokens >= 0),
    output_tokens bigint CHECK (output_tokens >= 0),
    cost numeric,
    settled_at timestamptz,
    corrected_by uuid REFERENCES users(id),
    CHECK ((source='reserved') = (settled_at IS NULL))
);
CREATE INDEX ix_usage_owner ON usage_ledger(user_id,reserved_at);
CREATE INDEX ix_usage_platform ON usage_ledger(reserved_at);
    """)


def downgrade():
    op.execute("""
        DROP TABLE usage_ledger, user_quotas;
        ALTER TABLE checkpoints DROP COLUMN blocked_at, DROP COLUMN checked_at,
            DROP COLUMN remaining, DROP COLUMN required, DROP COLUMN waited
    """)
