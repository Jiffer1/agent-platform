"""Shared process configuration."""
from pydantic import Field, PositiveInt
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_prefix="AGENT_", extra="ignore")

    database_url: str = Field(default="postgresql+psycopg://agent:agent@localhost:5432/agent")
    redis_url: str = "redis://localhost:6379/0"
    redis_stream: str = "agent:runs"
    redis_consumer_group: str = "agent-workers"
    lease_seconds: PositiveInt = 60
    retry_delay_seconds: PositiveInt = 30
    max_attempts: PositiveInt = 3
