from pydantic import BaseModel


class CounterRequest(BaseModel):
    user_id: str
    amount: float

class CounterServiceRequest(CounterRequest):
    transaction_id: str
    timestamp: int

class UpdateBalanceResponse(BaseModel):
    transaction_id: str
    balance: float
    

class BasicLoggingRequest(BaseModel):
    uuid: str


class LoggingMessageRequest(BasicLoggingRequest):
    message: str
