from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    LOGGING_SERVICE_URLS: str = "http://localhost:8001,http://localhost:8003,http://localhost:8004"
    COUNTER_SERVICE_HOST: str = "localhost"
    COUNTER_SERVICE_PORT: int = 8002
    RETRY_MAX_ATTEMPTS: int = 3
    RETRY_BASE_DELAY: float = 1
    RETRY_TIMEOUT: float = 5.0

    class Config:
        env_file = ".env"

    @property
    def logging_service_urls(self) -> list[str]:
        return [url.strip() for url in self.LOGGING_SERVICE_URLS.split(",")]


settings = Settings()
