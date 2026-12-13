import asyncio
import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pymongo import AsyncMongoClient
from pymongo.errors import DuplicateKeyError

from hotelcommon.avro_codec import PAYMENT_SCHEMA, RESERVATION_SCHEMA
from hotelcommon.db import setup_logging
from hotelcommon.messaging import TOPIC_PAYMENTS, TOPIC_RESERVATIONS, run_consumer

setup_logging()
log = logging.getLogger("notification")

MONGO_URL = os.getenv("MONGO_URL", "mongodb://mongo:27017")

STATUS_BY_EVENT = {
    "RESERVATION_CREATED": "PENDING",
    "RESERVATION_CONFIRMED": "CONFIRMED",
    "RESERVATION_CANCELLED": "CANCELLED",
    "RESERVATION_EXPIRED": "EXPIRED",
}

TEMPLATES = {
    "RESERVATION_CREATED": ("Бронь создана — ожидаем оплату",
                            "{guest_name}, номер в {hotel_name} на {check_in}–{check_out} удержан. Оплатите бронь."),
    "RESERVATION_CONFIRMED": ("Бронь подтверждена", "Ждём вас {check_in}! Бронь {reservation_id} оплачена."),
    "RESERVATION_CANCELLED": ("Бронь отменена", "Бронь {reservation_id} отменена: {reason}."),
    "RESERVATION_EXPIRED": ("Время оплаты истекло", "Бронь {reservation_id} снята: оплата не поступила вовремя."),
    "REFUND_REQUESTED": ("Оформляем возврат", "Оплата пришла после отмены брони {reservation_id} — деньги вернутся."),
    "PAYMENT_SUCCEEDED": ("Оплата прошла", "Списано {amount} ₸ за бронь {reservation_id}."),
    "PAYMENT_FAILED": ("Оплата не прошла", "Платёж за бронь {reservation_id} отклонён: {reason}."),
    "PAYMENT_REFUNDED": ("Деньги возвращены", "Возвращено {amount} ₸ за бронь {reservation_id}."),
}

client = AsyncMongoClient(MONGO_URL, tz_aware=True)
db = client.notification_db


async def handle(event, msg):
    et = event["event_type"]
    subject, template = TEMPLATES[et]
    values = {k: ("" if v is None else v) for k, v in event.items()}
    try:
        # дубли отсекаются
        await db.notifications.insert_one({
            "_id": event["event_id"],
            "reservation_id": event["reservation_id"],
            "guest_email": event["guest_email"],
            "event_type": et,
            "subject": subject,
            "body": template.format(**values),
            "created_at": event["occurred_at"],
            "topic": msg.topic,
        })
    except DuplicateKeyError:
        return

    # история брони
    update = {"$push": {"events": {"type": et, "at": event["occurred_at"],
                                   "reason": event["reason"], "source": msg.topic}},
              "$set": {"guest_email": event["guest_email"]}}
    if et in STATUS_BY_EVENT:
        update["$set"]["status"] = STATUS_BY_EVENT[et]
    if et.startswith("PAYMENT_"):
        update["$set"]["payment_status"] = et.removeprefix("PAYMENT_")
    await db.reservation_timeline.update_one({"_id": event["reservation_id"]}, update, upsert=True)
    log.info("%s → %s", et, event["guest_email"])


@asynccontextmanager
async def lifespan(app):
    task = asyncio.create_task(run_consumer(
        [TOPIC_RESERVATIONS, TOPIC_PAYMENTS], "notification-service", handle,
        {TOPIC_RESERVATIONS: RESERVATION_SCHEMA, TOPIC_PAYMENTS: PAYMENT_SCHEMA}))
    yield
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


app = FastAPI(title="Notification Service", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"service": "notification"}


@app.get("/notifications")
async def notifications(email: str, limit: int = 50):
    cur = db.notifications.find({"guest_email": email.lower()}).sort("created_at", -1).limit(limit)
    return [to_json(d) async for d in cur]


@app.get("/timeline/{reservation_id}")
async def timeline(reservation_id: str):
    doc = await db.reservation_timeline.find_one({"_id": reservation_id})
    if doc is None:
        raise HTTPException(404, "no events yet")
    doc["events"].sort(key=lambda e: e["at"])
    return to_json(doc)


@app.get("/stats")
async def stats():
    # агрегация MongoDB
    pipeline = [
        {"$group": {"_id": "$event_type", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
    ]
    cur = await db.notifications.aggregate(pipeline)
    return [d async for d in cur]


def to_json(obj):
    if isinstance(obj, dict):
        return {k: to_json(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [to_json(v) for v in obj]
    return obj.isoformat() if hasattr(obj, "isoformat") else obj
