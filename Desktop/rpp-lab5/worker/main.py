import asyncio, json, os
from pathlib import Path
from datetime import datetime, timezone
from decimal import Decimal
import aio_pika
from sqlalchemy import select
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
from models import Base, Account, Operation
from domain import calculate

DATABASE_URL = os.environ["DATABASE_URL"]
RABBITMQ_URL = os.environ["RABBITMQ_URL"]
engine = create_async_engine(DATABASE_URL, pool_pre_ping=True)
Session = async_sessionmaker(engine, expire_on_commit=False)

async def declare_events(channel):
    exchange = await channel.declare_exchange("loyalty.events", aio_pika.ExchangeType.FANOUT, durable=True)
    for name in ("notifier.events", "analytics.events"):
        queue = await channel.declare_queue(name, durable=True, arguments={"x-queue-type": "quorum"})
        await queue.bind(exchange)
    return exchange

async def process(payload, event_exchange):
    async with Session() as session:
        async with session.begin():
            existing = await session.get(Operation, payload["operation_id"])
            if existing:
                result = existing
            else:
                account = await session.get(Account, payload["customer_id"])
                if account is None:
                    account = Account(customer_id=payload["customer_id"], balance=0)
                    session.add(account)
                    await session.flush()
                balance = account.balance
                purchase = None
                returned = False
                if payload["type"] == "return":
                    purchase = (await session.scalars(select(Operation).where(
                        Operation.check_number == payload["check_number"],
                        Operation.type == "purchase", Operation.status == "applied"
                    ))).first()
                    returned = False
                    if purchase:
                        returned = (await session.scalars(select(Operation).where(
                            Operation.type == "return", Operation.check_number == payload["check_number"],
                            Operation.status == "applied"
                        ))).first() is not None
                elif payload["type"] == "purchase":
                    purchase = (await session.scalars(select(Operation).where(
                        Operation.check_number == payload["check_number"],
                        Operation.type == "purchase", Operation.status == "applied"
                    ))).first()
                delta, new_balance, reason = calculate(
                    payload, balance,
                    purchase.points_delta if purchase else None,
                    purchase.customer_id if purchase else None,
                    returned
                )
                status = "rejected" if reason else "applied"
                if not reason:
                    account.balance = new_balance
                result = Operation(
                    operation_id=payload["operation_id"], type=payload["type"],
                    customer_id=payload["customer_id"], store_id=payload["store_id"],
                    check_number=payload["check_number"],
                    amount=Decimal(payload["amount"]) if payload.get("amount") is not None else None,
                    points=payload.get("points"), points_delta=delta if not reason else 0,
                    balance_after=account.balance, status=status, reject_reason=reason,
                    occurred_at=datetime.fromisoformat(payload["occurred_at"])
                )
                session.add(result)
        event = {
            "operation_id": result.operation_id, "type": result.type,
            "customer_id": result.customer_id, "store_id": result.store_id,
            "status": result.status, "points_delta": result.points_delta,
            "balance_after": result.balance_after, "reject_reason": result.reject_reason,
            "processed_at": datetime.now(timezone.utc).isoformat()
        }
    message = aio_pika.Message(body=json.dumps(event).encode(), content_type="application/json",
        message_id=event["operation_id"], delivery_mode=aio_pika.DeliveryMode.PERSISTENT)
    await event_exchange.publish(message, routing_key="", mandatory=True)

async def main():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    connection = await aio_pika.connect_robust(RABBITMQ_URL)
    async with connection:
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        await channel.set_qos(prefetch_count=1)
        event_exchange = await declare_events(channel)
        exchange = await channel.declare_exchange("loyalty", aio_pika.ExchangeType.DIRECT, durable=True)
        queue = await channel.declare_queue("operations", durable=True, arguments={"x-queue-type": "quorum"})
        await queue.bind(exchange, routing_key="operation")
        Path("/tmp/worker-ready").touch()
        print("Worker запущен. Ожидание операций...")
        async with queue.iterator() as messages:
            async for message in messages:
                async with message.process():
                    payload = json.loads(message.body.decode())
                    await process(payload, event_exchange)
                    print("Обработана операция:", payload["operation_id"])

if __name__ == "__main__":
    asyncio.run(main())
