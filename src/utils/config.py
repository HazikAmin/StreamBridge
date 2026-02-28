"""
Settings
--------
Centralised, type-safe configuration via pydantic-settings.
Values are loaded from environment variables (12-factor app style).
"""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class KafkaSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="KAFKA_")

    bootstrap_servers: str = Field(..., description="Comma-separated broker addresses")
    topic: str = Field(..., description="Source Kafka topic")
    group_id: str = Field("airflow-pipeline-group")
    poll_timeout_s: float = Field(1.0, ge=0.1, le=30.0)
    max_records_per_run: int = Field(1000, ge=1, le=100_000)

    @field_validator("bootstrap_servers")
    @classmethod
    def non_empty(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("KAFKA_BOOTSTRAP_SERVERS must not be empty")
        return v


class PostgresSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="POSTGRES_")

    host: str = Field("localhost")
    port: int = Field(5432, ge=1, le=65535)
    db: str = Field(..., description="Database name")
    user: str = Field(..., description="Database user")
    password: str = Field(..., description="Database password")
    target_table: str = Field("events")

    @property
    def dsn(self) -> str:
        return (
            f"host={self.host} port={self.port} dbname={self.db} "
            f"user={self.user} password={self.password} "
            f"connect_timeout=10 application_name=kafka-airflow-pipeline"
        )


class AppSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    env: str = Field("development", pattern="^(development|staging|production)$")
    log_level: str = Field("INFO")

    kafka: KafkaSettings = Field(default_factory=KafkaSettings)
    postgres: PostgresSettings = Field(default_factory=PostgresSettings)


@lru_cache(maxsize=1)
def get_settings() -> AppSettings:
    """Return singleton settings instance (cached after first call)."""
    return AppSettings()


# Convenience alias used throughout the project
settings = get_settings()
