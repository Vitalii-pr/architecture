import logging
from collections import defaultdict
from threading import Lock

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI()


class Instance(BaseModel):
    host: str
    port: int


class Registration(BaseModel):
    name: str
    host: str
    port: int


_registry: dict[str, set[tuple[str, int]]] = defaultdict(set)
_lock = Lock()


@app.post("/register")
def register(reg: Registration):
    with _lock:
        _registry[reg.name].add((reg.host, reg.port))
    logger.info("registered %s -> %s:%s", reg.name, reg.host, reg.port)
    return {"status": "ok"}


@app.delete("/register")
def unregister(reg: Registration):
    with _lock:
        _registry[reg.name].discard((reg.host, reg.port))
    logger.info("unregistered %s -> %s:%s", reg.name, reg.host, reg.port)
    return {"status": "ok"}


@app.get("/services/{name}")
def get_service(name: str):
    with _lock:
        instances = list(_registry.get(name, set()))
    if not instances:
        raise HTTPException(status_code=404, detail=f"no instances registered for {name}")
    return {"instances": [Instance(host=h, port=p) for h, p in instances]}


@app.get("/services")
def list_services():
    with _lock:
        return {
            name: [Instance(host=h, port=p) for h, p in instances]
            for name, instances in _registry.items()
        }
