import uuid
import asyncio
import time
from typing import Callable, Awaitable
from config import settings
import httpx
from schemas import CounterServiceRequest, UpdateBalanceResponse


# Accumulated timing (in seconds) for requests to each service
timing = {
    "logging_service": 0.0,
    "counter_service": 0.0,
    "logging_service_calls": 0,
    "counter_service_calls": 0,
}


def reset_timing():
    timing["logging_service"] = 0.0
    timing["counter_service"] = 0.0
    timing["logging_service_calls"] = 0
    timing["counter_service_calls"] = 0


def generate_uuid():
    return str(uuid.uuid4())

def get_current_timestamp():
    return int(time.time())

async def with_retry(request_fn: Callable[[httpx.AsyncClient], Awaitable[httpx.Response]], service: str | None = None):
    last_exception = None
    for attempt in range(1, settings.RETRY_MAX_ATTEMPTS + 1):
        try:
            start = time.perf_counter()
            async with httpx.AsyncClient(timeout=settings.RETRY_TIMEOUT) as client:
                response = await request_fn(client)
                response.raise_for_status()
            elapsed = time.perf_counter() - start
            if service:
                timing[service] += elapsed
                timing[f"{service}_calls"] += 1
            return response.json()
        except (httpx.HTTPError, httpx.TimeoutException) as e:
            last_exception = e
            if attempt < settings.RETRY_MAX_ATTEMPTS:
                delay = settings.RETRY_BASE_DELAY * (2 ** (attempt - 1))
                await asyncio.sleep(delay)
    raise last_exception


async def send_message_to_logging_service(logging_request: CounterServiceRequest):
    return await with_retry(lambda client: client.post(
        f"http://{settings.LOGGING_SERVICE_HOST}:{settings.LOGGING_SERVICE_PORT}/",
        data=logging_request.model_dump_json(exclude={"timestamp"}),
    ), service="logging_service")


async def send_message_to_counter_service(counter_request: CounterServiceRequest) -> UpdateBalanceResponse:
    return await with_retry(lambda client: client.post(
        f"http://{settings.COUNTER_SERVICE_HOST}:{settings.COUNTER_SERVICE_PORT}/transaction",
        data=counter_request.model_dump_json(exclude={"transaction_id", "timestamp"}),
    ), service="counter_service")


async def get_logs():
    return await with_retry(lambda client: client.get(
        f"http://{settings.LOGGING_SERVICE_HOST}:{settings.LOGGING_SERVICE_PORT}/"
    ), service="logging_service")


async def get_transactions(user_id: str):
    return await with_retry(lambda client: client.get(
        f"http://{settings.LOGGING_SERVICE_HOST}:{settings.LOGGING_SERVICE_PORT}/transactions/{user_id}"
    ), service="logging_service")


async def get_balance(user_id: str):
    return await with_retry(lambda client: client.get(
        f"http://{settings.COUNTER_SERVICE_HOST}:{settings.COUNTER_SERVICE_PORT}/balance/{user_id}"
    ), service="counter_service")


async def get_all_balances():
    return await with_retry(lambda client: client.get(
        f"http://{settings.COUNTER_SERVICE_HOST}:{settings.COUNTER_SERVICE_PORT}/balances"
    ), service="counter_service")
