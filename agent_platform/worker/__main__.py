"""Start the Worker with python -m agent_platform.worker."""
import logging
from threading import Event
from uuid import uuid4

from redis import Redis

from agent_platform.agent import AgentRuntime, RuntimeSettings
from agent_platform.tools import ToolExecutor, create_default_registry
from agent_platform.config import ModelSettings, Settings
from agent_platform.events import RunEventPublisher, event_client
from agent_platform.models.openai import OpenAICompatibleProvider
from agent_platform.storage import PostgresRunStore, create_storage_engine
from agent_platform.worker.consumer import Worker
from agent_platform.worker.executor import RunExecutor


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    settings = Settings()
    limits = RuntimeSettings()
    tools = ToolExecutor(create_default_registry(), max_concurrency=limits.tool_concurrency,
                         timeout_seconds=limits.tool_timeout_seconds)
    executor = RunExecutor(AgentRuntime(OpenAICompatibleProvider(ModelSettings()), tools, limits))
    engine = create_storage_engine(settings)
    redis = Redis.from_url(settings.redis_url, socket_connect_timeout=5, socket_timeout=5)
    event_redis = event_client(settings)
    publisher = RunEventPublisher(event_redis, settings)
    worker = Worker(PostgresRunStore(engine, publisher.status), redis, executor,
                    settings, f"worker-{uuid4()}", publisher)
    try:
        worker.run_forever(Event())
    except KeyboardInterrupt:
        pass
    finally:
        redis.close()
        event_redis.close()
        engine.dispose()


if __name__ == "__main__":
    main()
