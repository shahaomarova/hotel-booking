import asyncio
import logging
import os
import random
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from hotelcommon.avro_codec import PAYMENT_SCHEMA, RESERVATION_SCHEMA
from hotelcommon.db import connect, setup_logging
from hotelcommon.messaging import (TOPIC_PAYMENTS, TOPIC_RESERVATIONS, add_to_outbox,
                                   new_event_id, now_utc, run_consumer, run_outbox_relay)

setup_logging()
log = logging.getLogger("payment")

DSN = os.getenv("PAYMENT_DSN", "postgresql://payment:payment@pg-payments:5432/payment_db")
FAILURE_RATE = float(os.getenv("PAYMENT_FAILURE_RATE", "0.1"))

# когда нужен возврат
REFUND_EVENTS = {"RESERVATION_CANCELLED", "RESERVATION_EXPIRED", "REFUND_REQUESTED"}


class State:
    pool = None


async def send_event(conn, p, event_type, guest_email, reason=None):
    event = {
        "event_id": new_event_id(),
        "event_type": event_type,
        "occurred_at": now_utc(),
        "reservation_id": str(p["reservation_id"]),
        "hotel_id": p["hotel_id"],
        "amount": p["amount"],
        "guest_email": guest_email,
        "reason": reason,
    }
    await add_to_outbox(conn, TOPIC_PAYMENTS, str(p["reservation_id"]), event, PAYMENT_SCHEMA)


async def charge(event):
    # имитация банка
    await asyncio.sleep(random.uniform(0.5, 1.5))
    if "fail" in event["guest_email"]:
        return "FAILED", "card declined"
    if random.random() < FAILURE_RATE:
        return "FAILED", "insufficient funds"
    return "SUCCEEDED", None


async def handle_reservation_event(event, msg):
    et = event["event_type"]
    res_id = uuid.UUID(event["reservation_id"])

    if et == "RESERVATION_CREATED":
        # уже оплачено?
        if await State.pool.fetchval("SELECT 1 FROM payments WHERE reservation_id=$1", res_id):
            return
        status, reason = await charge(event)
        async with State.pool.acquire() as conn:
            async with conn.transaction():
                p = await conn.fetchrow(
                    """INSERT INTO payments (id, reservation_id, hotel_id, amount, status, failure_reason)
                       VALUES ($1,$2,$3,$4,$5,$6)
                       ON CONFLICT (reservation_id) DO NOTHING RETURNING *""",
                    uuid.uuid4(), res_id, event["hotel_id"], event["total_price"], status, reason)
                if p is None:
                    return
                await send_event(conn, p, f"PAYMENT_{status}", event["guest_email"], reason)
        log.info("reservation %s: payment %s", res_id, status)

    elif et in REFUND_EVENTS:
        async with State.pool.acquire() as conn:
            async with conn.transaction():
                p = await conn.fetchrow(
                    """UPDATE payments SET status='REFUNDED', refunded_at=now()
                       WHERE reservation_id=$1 AND status='SUCCEEDED' RETURNING *""", res_id)
                if p:
                    await send_event(conn, p, "PAYMENT_REFUNDED", event["guest_email"], event["reason"])
                    log.info("reservation %s: refunded", res_id)


@asynccontextmanager
async def lifespan(app):
    State.pool = await connect(DSN, "pg-payments")
    tasks = [
        asyncio.create_task(run_outbox_relay(State.pool)),
        asyncio.create_task(run_consumer([TOPIC_RESERVATIONS], "payment-service",
                                         handle_reservation_event,
                                         {TOPIC_RESERVATIONS: RESERVATION_SCHEMA})),
    ]
    yield
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


app = FastAPI(title="Payment Service", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"service": "payment"}


@app.get("/payments")
async def list_payments(limit: int = 50):
    rows = await State.pool.fetch("SELECT * FROM payments ORDER BY created_at DESC LIMIT $1", limit)
    return [to_json(r) for r in rows]


@app.get("/payments/by-reservation/{reservation_id}")
async def by_reservation(reservation_id: uuid.UUID):
    r = await State.pool.fetchrow("SELECT * FROM payments WHERE reservation_id=$1", reservation_id)
    if r is None:
        raise HTTPException(404, "no payment yet")
    return to_json(r)


def to_json(row):
    out = {}
    for k, v in dict(row).items():
        if isinstance(v, uuid.UUID):
            v = str(v)
        elif hasattr(v, "isoformat"):
            v = v.isoformat()
        out[k] = v
    return out
