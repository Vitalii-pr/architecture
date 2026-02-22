from pydantic import BaseModel

class TransactionRequest(BaseModel):
    user_id: str
    amount: float

class UpdateBalanceResponse(BaseModel):
    user_id: str
    balance: float