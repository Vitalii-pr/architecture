import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaConnectionError
from fastapi import Depends, FastAPI, HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import async_session, init_db, get_session
from models import UserBalance
from schemas import UpdateBalanceResponse

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_TOPIC = os.environ["KAFKA_TOPIC"]
KAFKA_GROUP = os.environ["KAFKA_GROUP"]
KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_SERVERS"]

_consumer_task: asyncio.Task | None = None
_db_ready = False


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
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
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
    global _consumer_task, _db_ready
    await init_db()
    _db_ready = True
    _consumer_task = asyncio.create_task(consume_loop())
    try:
        yield
    finally:
        _consumer_task.cancel()
        try:
            await _consumer_task
        except asyncio.CancelledError:
            pass


app = FastAPI(lifespan=lifespan)


@app.get("/readyz")
async def readyz():
    if not _db_ready:
        raise HTTPException(status_code=503, detail="DB not ready")
    if _consumer_task is None or _consumer_task.done():
        raise HTTPException(status_code=503, detail="consumer not running")
    return {"status": "ready"}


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
