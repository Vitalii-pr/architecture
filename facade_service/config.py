from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    KAFKA_BOOTSTRAP_SERVERS: str
    KAFKA_TOPIC: str = "counter-transactions"

    NAMESPACE: str = "counter-system"
    LOGGING_SERVICE_NAME: str = "logging-service"
    COUNTER_SERVICE_NAME: str = "counter-service"

    DISCOVERY_TTL: float = 5.0
    RETRY_MAX_ATTEMPTS: int = 3
    RETRY_BASE_DELAY: float = 1.0
    RETRY_TIMEOUT: float = 5.0


settings = Settings()
