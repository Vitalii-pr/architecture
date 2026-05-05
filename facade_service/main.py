import asyncio
import json
import logging
from contextlib import asynccontextmanager

import httpx
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaConnectionError
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

import utils
from config import settings
from schemas import CounterRequest, CounterServiceRequest

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

producer: AIOKafkaProducer | None = None


async def start_producer() -> AIOKafkaProducer:
    p = AIOKafkaProducer(bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS)
    while True:
        try:
            await p.start()
            return p
        except KafkaConnectionError as e:
            logger.warning("kafka not ready, retrying in 3s: %s", e)
            await asyncio.sleep(3)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer
    producer = await start_producer()
    logger.info("kafka producer started")
    try:
        yield
    finally:
        await producer.stop()
        logger.info("kafka producer stopped")


app = FastAPI(lifespan=lifespan)


@app.get("/readyz")
async def readyz():
    if producer is None:
        raise HTTPException(status_code=503, detail="kafka producer not ready")
    return {"status": "ready"}


@app.post("/")
async def update_balance(counter_request: CounterRequest):
    counter_request_with_id = CounterServiceRequest(
        user_id=counter_request.user_id,
        amount=counter_request.amount,
        transaction_id=utils.generate_uuid(),
        timestamp=utils.get_current_timestamp(),
    )

    try:
        payload = counter_request_with_id.model_dump()
        await producer.send_and_wait(
            settings.KAFKA_TOPIC,
            json.dumps(payload).encode("utf-8"),
        )
        await utils.send_message_to_logging_service(counter_request_with_id)
        return {
            "status": "queued",
            "transaction_id": counter_request_with_id.transaction_id,
        }
    except httpx.HTTPError as e:
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/user/{user_id}")
async def get_user(user_id: str):
    balance_task = asyncio.create_task(_safe_get_balance(user_id))
    tx_task = asyncio.create_task(_safe_get_transactions(user_id))
    balance, transactions = await asyncio.gather(balance_task, tx_task)
    return JSONResponse({"balance": balance, "transactions": transactions})


@app.get("/accounts")
async def get_accounts():
    try:
        balances = await utils.get_all_balances()
        return JSONResponse({"balances": balances})
    except (httpx.HTTPError, RuntimeError) as e:
        logger.warning("get_all_balances failed: %s", e)
        return JSONResponse({"balances": None})


@app.get("/timing")
async def get_timing():
    return JSONResponse(utils.timing)


@app.post("/timing/reset")
async def reset_timing():
    utils.reset_timing()
    return JSONResponse({"status": "ok"})


async def _safe_get_balance(user_id: str):
    try:
        result = await utils.get_balance(user_id)
        return result.get("balance") if isinstance(result, dict) else result
    except (httpx.HTTPError, RuntimeError) as e:
        logger.warning("get_balance failed for %s: %s", user_id, e)
        return None


async def _safe_get_transactions(user_id: str):
    try:
        return await utils.get_transactions(user_id)
    except (httpx.HTTPError, RuntimeError) as e:
        logger.warning("get_transactions failed for %s: %s", user_id, e)
        return []
