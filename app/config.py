from functools import cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Settings read from environment variables (case-insensitive) or a local .env file."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "orders"
    # Consumers that share a group id split the topic's partitions between them.
    kafka_group_id: str = "order-processors"
    slow_work_seconds: float = 0.2
    # Consumers started from the dashboard join this group, separate from
    # KAFKA_GROUP_ID, so they do not take partitions from terminal consumers.
    dashboard_group_id: str = "dashboard-processors"


@cache
def get_settings() -> Settings:
    return Settings()
