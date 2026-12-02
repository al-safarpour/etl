from functools import lru_cache

from cryptography.fernet import Fernet
from pydantic import SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Global infrastructure configuration. Sources and pipelines live in PostgreSQL."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_env: str = "development"
    app_host: str = "0.0.0.0"
    app_port: int = 8000
    log_level: str = "INFO"
    log_dir: str = "/logs"
    log_max_bytes: int = 10 * 1024 * 1024
    log_backup_count: int = 5

    postgres_host: str = "postgres"
    postgres_port: int = 5432
    postgres_db: str = "replication"
    postgres_user: str = "replication"
    postgres_password: SecretStr

    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_connect_url: str = "http://debezium:8083"
    kafka_consumer_group: str = "clickhouse-replication"
    kafka_replication_factor: int = 1

    clickhouse_host: str = "clickhouse"
    clickhouse_port: int = 8123
    clickhouse_database: str = "replication"
    clickhouse_user: str = "replication"
    clickhouse_password: SecretStr
    clickhouse_secure: bool = False
    # Read-only account used by the MCP query server (app/mcp_server.py).
    clickhouse_readonly_user: str = "mcp_readonly"
    clickhouse_readonly_password: SecretStr | None = None

    # HS256 secret for the MCP server's bearer JWTs. Generate with: openssl rand -base64 48
    mcp_jwt_secret: SecretStr | None = None
    mcp_jwt_audience: str = "clickhouse-mcp"
    mcp_max_rows: int = 1000

    consumer_batch_size: int = 10_000
    consumer_flush_interval_seconds: float = 1.0

    api_key: SecretStr
    encryption_key: SecretStr

    # Directory shared with Kafka Connect (read-only there) for DirectoryConfigProvider secrets.
    connect_secrets_dir: str = "/secrets"
    reconcile_interval_seconds: int = 15

    @field_validator("encryption_key")
    @classmethod
    def _valid_fernet_key(cls, value: SecretStr) -> SecretStr:
        Fernet(value.get_secret_value().encode())  # raises ValueError on a malformed key
        return value

    @property
    def postgres_url(self) -> str:
        return (
            f"postgresql+psycopg://{self.postgres_user}:{self.postgres_password.get_secret_value()}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
