"""Shared process configuration."""
from pydantic import Field, PositiveInt, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_prefix="AGENT_", extra="ignore")

    database_url: str = Field(default="postgresql+psycopg://agent:agent@localhost:5432/agent")
    history_ttl_seconds: PositiveInt = 900
    system_prompt: str = ""
    cookie_secure: bool = False
    session_seconds: PositiveInt = 86400
    redis_url: str = "redis://localhost:6379/0"
    redis_stream: str = "agent:runs"
    redis_consumer_group: str = "agent-workers"
    lease_seconds: PositiveInt = 60
    retry_delay_seconds: PositiveInt = 30
    max_attempts: PositiveInt = 3
    event_retention_seconds: PositiveInt = 86400
    event_max_length: PositiveInt = 10000
    event_read_batch: PositiveInt = 100


class ModelSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_prefix="AGENT_MODEL_", extra="ignore")

    base_url: str = "https://api.openai.com/v1"
    api_key: SecretStr = SecretStr("")
    model: str = ""
    timeout_seconds: PositiveInt = 60
    include_usage: bool = True
