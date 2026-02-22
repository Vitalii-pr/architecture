from fastapi import FastAPI
from collections import defaultdict
from schemas import TransactionRequest, UpdateBalanceResponse

app = FastAPI()

user_balances = defaultdict(float)


@app.get("/")
async def root():
    return {"message": "Not implemented yet"}

@app.post("/transaction", response_model=UpdateBalanceResponse)
async def change_balance(transaction: TransactionRequest) -> UpdateBalanceResponse:
    user_balances[transaction.user_id] += transaction.amount
    return UpdateBalanceResponse(user_id=transaction.user_id, balance=user_balances[transaction.user_id])

@app.get("/balances", response_model=dict)
async def get_all_balances() -> dict:
    return dict(user_balances)

@app.get("/balance/{user_id}", response_model=UpdateBalanceResponse)
async def get_balance(user_id: str) -> UpdateBalanceResponse:
    return UpdateBalanceResponse(user_id=user_id, balance=user_balances[user_id])