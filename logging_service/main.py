import json
import os
import logging as py_logging
from contextlib import asynccontextmanager

import hazelcast
from fastapi import FastAPI, HTTPException
from schemas import LogMessage

py_logging.basicConfig(level=py_logging.INFO)
logger = py_logging.getLogger(__name__)

hz_client: hazelcast.HazelcastClient | None = None
messages_map = None


def parse_members(raw: str) -> list[str]:
    return [m.strip() for m in raw.split(",") if m.strip()]


@asynccontextmanager
async def lifespan(app: FastAPI):
    global hz_client, messages_map

    cluster_name = os.environ["HZ_CLUSTER_NAME"]
    members = parse_members(os.environ["HZ_MEMBERS"])
    map_name = os.environ.get("HZ_MAP_NAME", "messages")

    logger.info("connecting to Hazelcast cluster=%s members=%s", cluster_name, members)
    hz_client = hazelcast.HazelcastClient(
        cluster_name=cluster_name,
        cluster_members=members,
    )
    messages_map = hz_client.get_map(map_name).blocking()
    logger.info("connected to Hazelcast")

    yield

    hz_client.shutdown()
    logger.info("Hazelcast client shut down")


app = FastAPI(lifespan=lifespan)


@app.get("/readyz")
async def readyz():
    if messages_map is None:
        raise HTTPException(status_code=503, detail="Hazelcast not connected")
    return {"status": "ready"}


@app.post("/")
async def root(message: LogMessage):
    pod = os.environ.get("HOSTNAME", "logging")
    logger.info("[%s] received log: user=%s amount=%s tx=%s",
                pod, message.user_id, message.amount, message.transaction_id)
    entry = {"transaction_id": message.transaction_id, "amount": message.amount}
    existing = messages_map.get(message.user_id)
    transactions = json.loads(existing) if existing else []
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
