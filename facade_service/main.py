import asyncio
from fastapi import FastAPI
from fastapi.responses import JSONResponse
import httpx
import utils

from schemas import CounterRequest, CounterServiceRequest

app = FastAPI()




@app.post("/")
async def update_balance(counter_request: CounterRequest):
    counter_request_with_id = CounterServiceRequest(
        user_id=counter_request.user_id,
        amount=counter_request.amount,
        transaction_id=utils.generate_uuid(),
        timestamp=utils.get_current_timestamp()
    )

    try:
        response_message = await utils.send_message_to_counter_service(counter_request_with_id)
        await utils.send_message_to_logging_service(counter_request_with_id)
        return response_message
    except httpx.HTTPError as e:
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/user/{user_id}")
async def get_user(user_id: str):
    try:
        balance, transactions = await asyncio.gather(
            utils.get_balance(user_id),
            utils.get_transactions(user_id),
        )
        return JSONResponse({
            "balance": balance,
            "transactions": transactions,
        })
    except httpx.HTTPError as e:
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/accounts")
async def get_accounts():
    try:
        balances = await utils.get_all_balances()
        return JSONResponse({"balances": balances})
    except httpx.HTTPError as e:
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/timing")
async def get_timing():
    return JSONResponse(utils.timing)


@app.post("/timing/reset")
async def reset_timing():
    utils.reset_timing()
    return JSONResponse({"status": "ok"})
