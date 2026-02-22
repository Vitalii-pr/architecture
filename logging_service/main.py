from fastapi import FastAPI
from schemas import LogMessage
from collections import defaultdict

app = FastAPI()

logging = defaultdict(list)

@app.post("/")
async def root(message: LogMessage):
    logging[message.user_id].append({"transaction_id": message.transaction_id, "amount": message.amount})
    return {"status": "success"}

@app.get("/")
async def get_logs():
    return list(logging.values())

@app.get("/transactions/{user_id}")
async def get_transactions(user_id: str):
    return logging[user_id]