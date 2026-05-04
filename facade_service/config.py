from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    CONFIG_SERVER_URL: str = "http://localhost:8500"
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC: str = "counter-transactions"

    LOGGING_SERVICE_NAME: str = "logging-service"
    COUNTER_SERVICE_NAME: str = "counter-service"

    RETRY_MAX_ATTEMPTS: int = 3
    RETRY_BASE_DELAY: float = 1
    RETRY_TIMEOUT: float = 5.0
    DISCOVERY_TIMEOUT: float = 3.0

    class Config:
        env_file = ".env"


settings = Settings()
