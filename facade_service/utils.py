import asyncio
import random
import time
import uuid
from typing import Awaitable, Callable

import httpx

from config import settings
from schemas import CounterServiceRequest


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


def generate_uuid() -> str:
    return str(uuid.uuid4())


def get_current_timestamp() -> int:
    return int(time.time())


async def discover(service_name: str) -> list[str]:
    url = f"{settings.CONFIG_SERVER_URL}/services/{service_name}"
    async with httpx.AsyncClient(timeout=settings.DISCOVERY_TIMEOUT) as client:
        r = await client.get(url)
        r.raise_for_status()
        data = r.json()
    return [f"http://{i['host']}:{i['port']}" for i in data["instances"]]


async def pick_instance(service_name: str) -> str:
    instances = await discover(service_name)
    if not instances:
        raise RuntimeError(f"no instances for {service_name}")
    return random.choice(instances)


async def with_retry(
    request_fn: Callable[[httpx.AsyncClient], Awaitable[httpx.Response]],
    service: str | None = None,
):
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
    url = await pick_instance(settings.LOGGING_SERVICE_NAME)
    return await with_retry(
        lambda client: client.post(
            f"{url}/",
            json=logging_request.model_dump(exclude={"timestamp"}),
        ),
        service="logging_service",
    )


async def get_transactions(user_id: str):
    url = await pick_instance(settings.LOGGING_SERVICE_NAME)
    return await with_retry(
        lambda client: client.get(f"{url}/transactions/{user_id}"),
        service="logging_service",
    )


async def get_balance(user_id: str):
    url = await pick_instance(settings.COUNTER_SERVICE_NAME)
    return await with_retry(
        lambda client: client.get(f"{url}/balance/{user_id}"),
        service="counter_service",
    )


async def get_all_balances():
    url = await pick_instance(settings.COUNTER_SERVICE_NAME)
    return await with_retry(
        lambda client: client.get(f"{url}/balances"),
        service="counter_service",
    )
