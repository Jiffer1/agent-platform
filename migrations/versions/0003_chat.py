"""Owner-bound conversations and immutable messages."""
from alembic import op

revision = "0003_chat"
down_revision = "0002_auth"


def upgrade():
    op.execute("""
        CREATE TABLE conversations (
            id uuid PRIMARY KEY, user_id uuid NOT NULL REFERENCES users,
            title varchar(120) NOT NULL, version integer NOT NULL DEFAULT 0,
            created_at timestamptz NOT NULL DEFAULT now(), UNIQUE(id,user_id)
        );
        CREATE INDEX chat_owner ON conversations(user_id,created_at DESC);
        ALTER TABLE runs ADD COLUMN conversation_id uuid, ADD COLUMN message_no integer,
            ADD FOREIGN KEY(conversation_id,user_id) REFERENCES conversations(id,user_id),
            ADD CHECK ((conversation_id IS NULL AND message_no IS NULL) OR
                (conversation_id IS NOT NULL AND message_no IS NOT NULL AND user_id IS NOT NULL));
        CREATE UNIQUE INDEX active_chat ON runs(conversation_id)
            WHERE status NOT IN ('failed','succeeded');
        CREATE INDEX chat_attempts ON runs(conversation_id,message_no,created_at DESC);
        CREATE TABLE messages (
            conversation_id uuid REFERENCES conversations, seq integer NOT NULL,
            role varchar NOT NULL CHECK(role IN ('user','assistant')), content text NOT NULL,
            run_id uuid NOT NULL REFERENCES runs, created_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY(conversation_id,seq)
        );
        ALTER TABLE runs ADD CONSTRAINT user_message FOREIGN KEY(conversation_id,message_no)
            REFERENCES messages(conversation_id,seq) DEFERRABLE INITIALLY DEFERRED
    """)


def downgrade():
    op.execute("""
        ALTER TABLE runs DROP CONSTRAINT user_message;
        DROP TABLE messages;
        ALTER TABLE runs DROP COLUMN conversation_id, DROP COLUMN message_no;
        DROP TABLE conversations
    """)
