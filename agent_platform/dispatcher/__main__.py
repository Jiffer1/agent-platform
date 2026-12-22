"""Start the independent Outbox publishing process."""
import logging

from redis import Redis

from agent_platform.config import Settings
from agent_platform.dispatcher.publisher import OutboxDispatcher
from agent_platform.storage import PostgresOutboxStore, create_storage_engine


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    settings = Settings()
    timeout = min(5.0, settings.lease_seconds / 3)
    engine = create_storage_engine(settings)
    redis = Redis.from_url(
        settings.redis_url,
        socket_connect_timeout=timeout,
        socket_timeout=timeout,
    )
    try:
        OutboxDispatcher(
            PostgresOutboxStore(engine), redis, settings.redis_stream, settings.lease_seconds
        ).run_forever()
    except KeyboardInterrupt:
        pass
    finally:
        redis.close()
        engine.dispose()


if __name__ == "__main__":
    main()
