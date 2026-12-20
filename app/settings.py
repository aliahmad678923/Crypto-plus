"""All settings in one place.

Values come from environment variables, which Docker Compose loads from the
.env file. The CoinGecko key is only ever read from there, never written in code.
"""
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # extra="ignore": .env also holds values for other containers (e.g. Grafana)
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Data sources
    binance_url: str = "https://api.binance.com"
    coingecko_url: str = "https://api.coingecko.com"
    coingecko_api_key: str = ""

    # PostgreSQL
    postgres_host: str = "postgres"
    postgres_port: int = 5432
    postgres_user: str = "crypto"
    postgres_password: str = "crypto123"
    postgres_db: str = "cryptopulse"

    # RabbitMQ
    rabbitmq_host: str = "rabbitmq"
    rabbitmq_user: str = "crypto"
    rabbitmq_password: str = "crypto123"

    # Redis, Pushgateway
    redis_host: str = "redis"
    pushgateway_address: str = "pushgateway:9091"

    # Folders (Docker volumes)
    staging_dir: str = "/staging"
    inbox_dir: str = "/inbox"

    # Coins shown as cards on the dashboard
    watchlist: list[str] = ["BTC", "ETH", "BNB", "XRP"]

    # Extra seconds each worker spends per batch, so the scaling demo is easy
    # to see in Grafana. Set it to 0 in .env for full speed.
    demo_delay_seconds: float = 3

    @property
    def database_url(self) -> str:
        return (f"postgresql://{self.postgres_user}:{self.postgres_password}"
                f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}")


settings = Settings()
