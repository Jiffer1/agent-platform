"""Account identity, revocable sessions and nullable ownership for legacy runs."""
from alembic import op

revision = "0002_auth"
down_revision = "0001"


def upgrade():
    op.execute("""
        CREATE TABLE users (
            id UUID PRIMARY KEY, username VARCHAR(64) UNIQUE NOT NULL,
            password_hash VARCHAR NOT NULL, active BOOLEAN NOT NULL DEFAULT TRUE,
            role VARCHAR(8) NOT NULL CONSTRAINT ck_users_role CHECK (role IN ('user','admin'))
        )
    """)
    op.execute("""
        CREATE TABLE sessions (
            digest VARCHAR(64) PRIMARY KEY, user_id UUID NOT NULL REFERENCES users(id),
            expires_at TIMESTAMPTZ NOT NULL
        )
    """)
    op.execute("""
        CREATE TABLE auth_limits (
            bucket VARCHAR PRIMARY KEY, hits INTEGER NOT NULL, expires_at TIMESTAMPTZ NOT NULL
        )
    """)
    op.execute("CREATE INDEX ix_sessions_user_id ON sessions(user_id)")
    op.execute("CREATE INDEX ix_sessions_expires_at ON sessions(expires_at)")
    op.execute("CREATE INDEX ix_auth_limits_expires_at ON auth_limits(expires_at)")
    op.execute("ALTER TABLE runs ADD COLUMN user_id UUID REFERENCES users(id)")
    op.execute("CREATE INDEX ix_runs_user_id ON runs(user_id)")


def downgrade():
    op.drop_column("runs", "user_id")
    op.drop_table("auth_limits")
    op.drop_table("sessions")
    op.drop_table("users")
