from alembic import op

revision = "0005_checkpoint"
down_revision = "0004_trace"


def upgrade():
    op.execute("""
        ALTER TABLE runs ADD COLUMN recovery_count integer NOT NULL DEFAULT 0;
        CREATE TABLE checkpoints (
            run_id uuid PRIMARY KEY REFERENCES runs, attempt integer NOT NULL,
            deadline timestamptz NOT NULL, phase varchar NOT NULL,
            config jsonb NOT NULL, progress jsonb NOT NULL
        )
    """)


def downgrade():
    op.drop_table("checkpoints")
    op.drop_column("runs", "recovery_count")
