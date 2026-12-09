"""Settings for code that runs on your Mac or in Airflow, read from environment variables or .env."""

from functools import lru_cache
from typing import Literal

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

# One Unity Catalog catalog per cloud environment.
CATALOGS: dict[str, str] = {"dev": "energiewende_dev", "prod": "energiewende"}


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # local: files under ./data on your Mac · dev / prod: Azure (from Segment 7)
    pipeline_env: Literal["local", "dev", "prod"] = "local"
    local_data_root: str = "./data"
    # ADLS Gen2 storage account name, created by Terraform in Segment 7
    storage_account: str | None = None

    # Kafka and Schema Registry: Docker on your Mac by default, Confluent Cloud when the keys are set
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_api_key: str | None = None
    kafka_api_secret: SecretStr | None = None
    schema_registry_url: str = "http://localhost:8081"
    schema_registry_api_key: str | None = None
    schema_registry_api_secret: SecretStr | None = None

    @property
    def catalog(self) -> str | None:
        return CATALOGS.get(self.pipeline_env)

    @property
    def landing_root(self) -> str:
        """Where raw batch files land: ./data/landing locally, the ADLS 'landing' container in the cloud."""
        if self.pipeline_env == "local":
            return f"{self.local_data_root.rstrip('/')}/landing"
        if not self.storage_account:
            raise ValueError("STORAGE_ACCOUNT must be set when PIPELINE_ENV is dev or prod")
        return f"abfss://landing@{self.storage_account}.dfs.core.windows.net/{self.pipeline_env}"

    def kafka_config(self) -> dict[str, str]:
        """librdkafka settings: plain text locally, SASL_SSL with an API key for Confluent Cloud."""
        config = {"bootstrap.servers": self.kafka_bootstrap_servers}
        if self.kafka_api_key and self.kafka_api_secret:
            config |= {
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN",
                "sasl.username": self.kafka_api_key,
                "sasl.password": self.kafka_api_secret.get_secret_value(),
            }
        return config

    def schema_registry_config(self) -> dict[str, str]:
        config = {"url": self.schema_registry_url}
        if self.schema_registry_api_key and self.schema_registry_api_secret:
            secret = self.schema_registry_api_secret.get_secret_value()
            config["basic.auth.user.info"] = f"{self.schema_registry_api_key}:{secret}"
        return config


@lru_cache
def get_settings() -> Settings:
    return Settings()
