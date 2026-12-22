from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

from agent_platform.config import Settings
from agent_platform.storage.postgres import PostgresOutboxStore, PostgresRunStore


def create_storage_engine(settings: Settings | None = None) -> Engine:
    config = settings if settings is not None else Settings()
    return create_engine(
        config.database_url, pool_pre_ping=True,
        connect_args={"options": "-c timezone=UTC"},
    )


__all__ = ["PostgresRunStore", "PostgresOutboxStore", "create_storage_engine"]
