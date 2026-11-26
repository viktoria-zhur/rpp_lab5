import asyncio, json, os
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
import aio_pika

URL = os.environ["RABBITMQ_URL"]
stores = {}
received = 0
consumer_task = None
connection = None

def new_stats():
    return {"accepted_purchase": 0, "accepted_return": 0, "accepted_redeem": 0,
            "rejected": 0, "points_accrued": 0, "points_returned": 0, "points_redeemed": 0}

async def consume():
    global received
    channel = await connection.channel()
    exchange = await channel.declare_exchange("loyalty.events", aio_pika.ExchangeType.FANOUT, durable=True)
    queue = await channel.declare_queue("analytics.events", durable=True, arguments={"x-queue-type": "quorum"})
    await queue.bind(exchange)
    await channel.set_qos(prefetch_count=1)
    async with queue.iterator() as messages:
        async for message in messages:
            async with message.process():
                event = json.loads(message.body.decode())
                received += 1
                data = stores.setdefault(event["store_id"], new_stats())
                if event["status"] == "rejected":
                    data["rejected"] += 1
                elif event["type"] == "purchase":
                    data["accepted_purchase"] += 1
                    data["points_accrued"] += max(event["points_delta"], 0)
                elif event["type"] == "return":
                    data["accepted_return"] += 1
                    data["points_returned"] += abs(event["points_delta"])
                elif event["type"] == "redeem":
                    data["accepted_redeem"] += 1
                    data["points_redeemed"] += abs(event["points_delta"])
                print("Статистика обновлена для магазина:", event["store_id"])

@asynccontextmanager
async def lifespan(app: FastAPI):
    global connection, consumer_task
    connection = await aio_pika.connect_robust(URL)
    consumer_task = asyncio.create_task(consume())
    yield
    consumer_task.cancel()
    try:
        await consumer_task
    except asyncio.CancelledError:
        pass
    await connection.close()

app = FastAPI(title="Loyalty Analytics", lifespan=lifespan)

@app.get("/stores")
async def get_stores():
    return [{"store_id": key, **value} for key, value in stores.items()]

@app.get("/stores/{store_id}")
async def get_store(store_id: str):
    if store_id not in stores:
        raise HTTPException(status_code=404, detail="Магазин не найден")
    return {"store_id": store_id, **stores[store_id]}

@app.get("/stats")
async def stats():
    return {"received_events": received}
