import json
import os
from datetime import datetime
from decimal import Decimal
from contextlib import asynccontextmanager

import aio_pika
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, field_validator
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker

from models import Account, Operation

DATABASE_URL = os.environ["DATABASE_URL"]
RABBITMQ_URL = os.environ["RABBITMQ_URL"]
engine = create_async_engine(DATABASE_URL, pool_pre_ping=True)
Session = async_sessionmaker(engine, expire_on_commit=False)
connection = None
channel = None
exchange = None

class OperationIn(BaseModel):
    operation_id: str = Field(min_length=1)
    type: str
    customer_id: str = Field(min_length=1)
    store_id: str = Field(min_length=1)
    check_number: str = Field(min_length=1)
    occurred_at: datetime
    amount: Decimal | None = None
    points: int | None = None

    @field_validator("type")
    @classmethod
    def valid_type(cls, value):
        if value not in {"purchase", "return", "redeem"}:
            raise ValueError("type должен быть purchase, return или redeem")
        return value

    @field_validator("amount")
    @classmethod
    def positive_amount(cls, value):
        if value is not None and value <= 0:
            raise ValueError("amount должен быть положительным")
        return value

    @field_validator("points")
    @classmethod
    def positive_points(cls, value):
        if value is not None and value <= 0:
            raise ValueError("points должен быть положительным")
        return value

    def check_fields(self):
        if self.type in {"purchase", "redeem"} and self.amount is None:
            raise ValueError("Для purchase и redeem требуется amount")
        if self.type == "redeem" and self.points is None:
            raise ValueError("Для redeem требуется points")
        if self.type != "redeem" and self.points is not None:
            raise ValueError("points допустим только для redeem")
        if self.type == "return" and self.amount is not None:
            raise ValueError("Для return поле amount отсутствует")

@asynccontextmanager
async def lifespan(app: FastAPI):
    global connection, channel, exchange
    connection = await aio_pika.connect_robust(RABBITMQ_URL)
    channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
    exchange = await channel.declare_exchange("loyalty", aio_pika.ExchangeType.DIRECT, durable=True)
    queue = await channel.declare_queue("operations", durable=True,
                                        arguments={"x-queue-type": "quorum"})
    await queue.bind(exchange, routing_key="operation")
    yield
    await connection.close()
    await engine.dispose()

app = FastAPI(title="Loyalty API", version="1.0.0", lifespan=lifespan)

@app.post("/operations", status_code=202)
async def create_operation(operation: OperationIn):
    try:
        operation.check_fields()
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    payload = operation.model_dump(mode="json")
    message = aio_pika.Message(
        body=json.dumps(payload).encode(),
        content_type="application/json",
        message_id=operation.operation_id,
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )
    try:
        await exchange.publish(message, routing_key="operation", mandatory=True)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Не удалось опубликовать сообщение: {exc}")
    return {"operation_id": operation.operation_id}

@app.get("/operations/{operation_id}")
async def get_operation(operation_id: str):
    async with Session() as session:
        result = await session.get(Operation, operation_id)
        if not result:
            raise HTTPException(status_code=404, detail="Операция ещё не обработана")
        return {
            "operation_id": result.operation_id, "type": result.type,
            "customer_id": result.customer_id, "store_id": result.store_id,
            "status": result.status, "points_delta": result.points_delta,
            "balance_after": result.balance_after, "reject_reason": result.reject_reason,
        }

@app.get("/accounts/{customer_id}")
async def get_account(customer_id: str):
    async with Session() as session:
        account = await session.get(Account, customer_id)
        if not account:
            raise HTTPException(status_code=404, detail="Покупатель не найден")
        rows = (await session.scalars(
            select(Operation).where(Operation.customer_id == customer_id)
            .order_by(Operation.processed_at.desc()).limit(20)
        )).all()
        return {"customer_id": customer_id, "balance": account.balance,
                "operations": [{
                    "operation_id": x.operation_id, "type": x.type, "store_id": x.store_id,
                    "check_number": x.check_number, "amount": str(x.amount) if x.amount is not None else None,
                    "points_delta": x.points_delta, "balance_after": x.balance_after,
                    "status": x.status, "reject_reason": x.reject_reason,
                    "occurred_at": x.occurred_at.isoformat()
                } for x in rows]}

@app.get("/health")
async def health():
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        await channel.get_exchange("loyalty")
        return {"status": "ok", "database": "ok", "rabbitmq": "ok"}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc))
