from pydantic import BaseModel

class LogMessage(BaseModel):
    transaction_id: str
    user_id: str
    amount: float