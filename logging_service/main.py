import asyncio
import json
import os
import logging as py_logging
from contextlib import asynccontextmanager

import hazelcast
import httpx
from fastapi import FastAPI
from schemas import LogMessage

py_logging.basicConfig(level=py_logging.INFO)
logger = py_logging.getLogger(__name__)

hz_client: hazelcast.HazelcastClient | None = None
messages_map = None


async def register_with_config_server():
    config_url = os.environ.get("CONFIG_SERVER_URL")
    service_name = os.environ.get("SERVICE_NAME", "logging-service")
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


@asynccontextmanager
async def lifespan(app: FastAPI):
    global hz_client, messages_map

    hz_port = int(os.environ.get("HAZELCAST_PORT", 5701))
    hz_host = os.environ.get("HAZELCAST_HOST", "localhost")
    cluster_members = [f"{hz_host}:{hz_port}"]

    logger.info(f"Connecting to Hazelcast cluster at {cluster_members}")
    hz_client = hazelcast.HazelcastClient(
        cluster_name="dev",
        cluster_members=cluster_members,
    )
    messages_map = hz_client.get_map("messages").blocking()
    logger.info("Connected to Hazelcast")

    await register_with_config_server()

    yield

    hz_client.shutdown()
    logger.info("Hazelcast client shut down")


app = FastAPI(lifespan=lifespan)


@app.post("/")
async def root(message: LogMessage):
    instance = os.environ.get("SERVICE_HOST", "logging")
    logger.info("[%s] received log: user=%s amount=%s tx=%s",
                instance, message.user_id, message.amount, message.transaction_id)
    entry = {"transaction_id": message.transaction_id, "amount": message.amount}
    existing = messages_map.get(message.user_id)
    if existing:
        transactions = json.loads(existing)
    else:
        transactions = []
    transactions.append(entry)
    messages_map.put(message.user_id, json.dumps(transactions))
    return {"status": "success"}


@app.get("/")
async def get_logs():
    result = []
    for key in messages_map.key_set():
        value = messages_map.get(key)
        if value:
            result.append(json.loads(value))
    return result


@app.get("/transactions/{user_id}")
async def get_transactions(user_id: str):
    value = messages_map.get(user_id)
    if value:
        return json.loads(value)
    return []
