"""Start the Worker with python -m agent_platform.worker."""
import logging
from threading import Event
from uuid import uuid4

from redis import Redis

from agent_platform.agent import AgentRuntime
from agent_platform.config import ModelSettings, Settings
from agent_platform.models.openai import OpenAICompatibleProvider
from agent_platform.storage import PostgresRunStore, create_storage_engine
from agent_platform.worker.consumer import Worker
from agent_platform.worker.executor import RunExecutor


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    settings = Settings()
    executor = RunExecutor(AgentRuntime(OpenAICompatibleProvider(ModelSettings())))
    engine = create_storage_engine(settings)
    redis = Redis.from_url(settings.redis_url, socket_connect_timeout=5, socket_timeout=5)
    worker = Worker(PostgresRunStore(engine), redis, executor,
                    settings, f"worker-{uuid4()}")
    try:
        worker.run_forever(Event())
    except KeyboardInterrupt:
        pass
    finally:
        redis.close()
        engine.dispose()


if __name__ == "__main__":
    main()
