from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    LOGGING_SERVICE_HOST: str = "localhost"
    LOGGING_SERVICE_PORT: int = 8001
    COUNTER_SERVICE_HOST: str = "localhost"
    COUNTER_SERVICE_PORT: int = 8002
    RETRY_MAX_ATTEMPTS: int = 3
    RETRY_BASE_DELAY: float = 1
    RETRY_TIMEOUT: float = 5.0

    class Config:
        env_file = ".env"


settings = Settings()
