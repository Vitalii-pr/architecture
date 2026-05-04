import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager

import httpx
from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaConnectionError
from fastapi import Depends, FastAPI
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import async_session, init_db, get_session
from models import UserBalance
from schemas import UpdateBalanceResponse

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_TOPIC = "counter-transactions"
KAFKA_GROUP = "counter-service-group"


async def register_with_config_server():
    config_url = os.environ.get("CONFIG_SERVER_URL")
    service_name = os.environ.get("SERVICE_NAME", "counter-service")
    service_host = os.environ.get("SERVICE_HOST")
    service_port = int(os.environ.get("SERVICE_PORT", "8080"))
    if not (config_url and service_host):
        logger.warning("CONFIG_SERVER_URL or SERVICE_HOST not set — skipping registration")
        return
    payload = {"name": service_name, "host": service_host, "port": service_port}
    for attempt in range(1, 6):
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                r = await client.post(f"{config_url}/register", json=payload)
                r.raise_for_status()
            logger.info("registered with config-server: %s", payload)
            return
        except Exception as e:
            logger.warning("register attempt %s failed: %s", attempt, e)
            await asyncio.sleep(2)
    logger.error("failed to register with config-server after 5 attempts")


async def apply_transaction(payload: dict):
    user_id = payload["user_id"]
    amount = float(payload["amount"])
    async with async_session() as session:
        user = await session.get(UserBalance, user_id)
        if user is None:
            user = UserBalance(user_id=user_id, balance=amount)
            session.add(user)
        else:
            user.balance += amount
        await session.commit()
    logger.info("applied transaction: user=%s delta=%s", user_id, amount)


async def consume_loop():
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=bootstrap,
        group_id=KAFKA_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    while True:
        try:
            await consumer.start()
            break
        except KafkaConnectionError as e:
            logger.warning("kafka not ready, retrying in 3s: %s", e)
            await asyncio.sleep(3)

    logger.info("kafka consumer started, group=%s topic=%s", KAFKA_GROUP, KAFKA_TOPIC)
    try:
        async for msg in consumer:
            try:
                payload = json.loads(msg.value)
                await apply_transaction(payload)
                await consumer.commit()
            except Exception as e:
                logger.exception("failed to process message: %s", e)
    finally:
        await consumer.stop()
        logger.info("kafka consumer stopped")


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    await register_with_config_server()
    consumer_task = asyncio.create_task(consume_loop())
    try:
        yield
    finally:
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass


app = FastAPI(lifespan=lifespan)


@app.get("/")
async def root():
    return {"status": "ok"}


@app.get("/balances", response_model=dict)
async def get_all_balances(
    session: AsyncSession = Depends(get_session),
) -> dict:
    result = await session.execute(select(UserBalance))
    users = result.scalars().all()
    return {u.user_id: u.balance for u in users}


@app.get("/balance/{user_id}", response_model=UpdateBalanceResponse)
async def get_balance(
    user_id: str,
    session: AsyncSession = Depends(get_session),
) -> UpdateBalanceResponse:
    user = await session.get(UserBalance, user_id)
    balance = user.balance if user else 0.0
    return UpdateBalanceResponse(user_id=user_id, balance=balance)
