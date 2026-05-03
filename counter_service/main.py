from contextlib import asynccontextmanager

from fastapi import FastAPI, Depends
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import init_db, get_session
from models import UserBalance
from schemas import TransactionRequest, UpdateBalanceResponse


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    yield


app = FastAPI(lifespan=lifespan)


@app.get("/")
async def root():
    return {"message": "Not implemented yet"}


@app.post("/transaction", response_model=UpdateBalanceResponse)
async def change_balance(
    transaction: TransactionRequest,
    session: AsyncSession = Depends(get_session),
) -> UpdateBalanceResponse:
    print(transaction)
    user = await session.get(UserBalance, transaction.user_id)
    if user is None:
        user = UserBalance(user_id=transaction.user_id, balance=transaction.amount)
        session.add(user)
    else:
        user.balance += transaction.amount
    await session.commit()
    return UpdateBalanceResponse(user_id=user.user_id, balance=user.balance)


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
