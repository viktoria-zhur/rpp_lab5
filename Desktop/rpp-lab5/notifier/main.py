import asyncio, json, os, random
from contextlib import asynccontextmanager
from fastapi import FastAPI
import aio_pika

URL = os.environ["RABBITMQ_URL"]
MIN_DELAY = int(os.getenv("MIN_DELAY_MS", "200"))
MAX_DELAY = int(os.getenv("MAX_DELAY_MS", "1500"))
UNSUBSCRIBED = {x.strip() for x in os.getenv("UNSUBSCRIBED", "").split(",") if x.strip()}
notifications = []
received = 0
sent = 0
consumer_task = None
connection = None

async def consume():
    global received, sent
    channel = await connection.channel()
    exchange = await channel.declare_exchange("loyalty.events", aio_pika.ExchangeType.FANOUT, durable=True)
    queue = await channel.declare_queue("notifier.events", durable=True, arguments={"x-queue-type": "quorum"})
    await queue.bind(exchange)
    await channel.set_qos(prefetch_count=1)
    async with queue.iterator() as messages:
        async for message in messages:
            async with message.process():
                event = json.loads(message.body.decode())
                received += 1
                customer = event["customer_id"]
                if customer in UNSUBSCRIBED:
                    print("Покупатель отписался, уведомление пропущено:", customer)
                    continue
                delta = event["points_delta"]
                if event["status"] == "rejected":
                    body = f'Операция отклонена: {event["reject_reason"]}'
                elif delta > 0:
                    body = f"Начислено {delta} баллов, баланс {event['balance_after']}"
                else:
                    body = f"Списано {abs(delta)} баллов, баланс {event['balance_after']}"
                await asyncio.sleep(random.randint(MIN_DELAY, MAX_DELAY) / 1000)
                notifications.append({"customer_id": customer, "operation_id": event["operation_id"], "text": body})
                sent += 1
                print("Уведомление отправлено:", body)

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

app = FastAPI(title="Loyalty Notifier", lifespan=lifespan)

@app.get("/notifications")
async def get_notifications(customer_id: str):
    return [x for x in notifications if x["customer_id"] == customer_id]

@app.get("/stats")
async def stats():
    return {"received_events": received, "sent_notifications": sent}
