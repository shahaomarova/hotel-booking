import asyncio
import logging
import uuid
from contextlib import asynccontextmanager
from datetime import date

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse, PlainTextResponse

from hotelcommon.avro_codec import PAYMENT_SCHEMA
from hotelcommon.db import connect, setup_logging
from hotelcommon.messaging import TOPIC_PAYMENTS, run_consumer, run_outbox_relay

from . import queries, reservations
from .config import EXPIRER_INTERVAL_SECONDS, PRIMARY_DSN, REPLICA_DSN, RESERVATION_TTL_SECONDS
from .models import ReservationRequest
from .reservations import BookingError

setup_logging()
log = logging.getLogger("booking")


class State:
    primary = None
    replica = None
    router = None


async def handle_payment_event(event, msg):
    async with State.primary.acquire() as conn:
        async with conn.transaction():
            et = event["event_type"]
            if et == "PAYMENT_SUCCEEDED":
                result = await reservations.on_payment_succeeded(conn, event["reservation_id"])
            elif et == "PAYMENT_FAILED":
                result = await reservations.on_payment_failed(
                    conn, event["reservation_id"], event["reason"])
            else:
                result = "ignored"
            log.info("%s for %s → %s", et, event["reservation_id"], result)


async def expirer_loop():
    while True:
        try:
            n = await reservations.expire_pending(State.primary)
            if n:
                log.info("expired %d reservation(s)", n)
        except Exception as exc:
            log.warning("expirer error: %r", exc)
        await asyncio.sleep(EXPIRER_INTERVAL_SECONDS)


@asynccontextmanager
async def lifespan(app):
    State.primary = await connect(PRIMARY_DSN, "pg-primary")
    try:
        State.replica = await connect(REPLICA_DSN, "pg-replica", attempts=15)
    except RuntimeError:
        log.error("replica unavailable, reading from primary")
    State.router = queries.ReadRouter(State.primary, State.replica)

    tasks = [
        asyncio.create_task(expirer_loop()),
        asyncio.create_task(run_outbox_relay(State.primary)),
        asyncio.create_task(run_consumer([TOPIC_PAYMENTS], "booking-service",
                                         handle_payment_event, {TOPIC_PAYMENTS: PAYMENT_SCHEMA})),
    ]
    yield
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


app = FastAPI(title="Booking Service", lifespan=lifespan)


@app.exception_handler(BookingError)
async def booking_error_handler(request: Request, exc: BookingError):
    return JSONResponse(status_code=exc.status_code, content={"detail": str(exc)})


@app.get("/health")
async def health():
    return {"service": "booking", "replica": State.replica is not None,
            "last_read_source": State.router.last_source}


# каталог
@app.get("/cities")
async def cities():
    rows = await State.router.fetch("SELECT DISTINCT city FROM hotels ORDER BY city")
    return [r["city"] for r in rows]


@app.get("/hotels/{hotel_id}")
async def hotel(hotel_id: int):
    rows = await State.router.fetch(
        """SELECT h.*, json_agg(json_build_object('id', rt.id, 'name', rt.name,
                    'capacity', rt.capacity, 'price_per_night', rt.price_per_night,
                    'total_rooms', rt.total_rooms, 'amenities', rt.amenities)
                    ORDER BY rt.price_per_night)::jsonb AS room_types
           FROM hotels h LEFT JOIN room_types rt ON rt.hotel_id = h.id
           WHERE h.id = $1 GROUP BY h.id""", hotel_id)
    if not rows:
        raise HTTPException(404, "hotel not found")
    return dict(rows[0])


@app.get("/search")
async def search(city: str, check_in: date, check_out: date,
                 guests: int = Query(1, ge=1, le=10), rooms: int = Query(1, ge=1, le=5)):
    if check_out <= check_in:
        raise HTTPException(422, "check_out must be after check_in")
    results = await queries.search(State.router, city, check_in, check_out, guests, rooms)
    return {"read_from": State.router.last_source, "count": len(results), "results": results}


# брони
@app.post("/reservations", status_code=201)
async def create_reservation(req: ReservationRequest, idempotency_key: str | None = Header(None)):
    key = idempotency_key or str(uuid.uuid4())
    row, created = await reservations.create_reservation(State.primary, req, key)
    body = {**to_json(row), "payment_deadline_seconds": RESERVATION_TTL_SECONDS}
    return JSONResponse(status_code=201 if created else 200, content=body)


@app.get("/reservations/{reservation_id}")
async def get_reservation(reservation_id: uuid.UUID):
    # читаем с primary
    row = await State.primary.fetchrow(
        """SELECT r.*, h.name AS hotel_name, rt.name AS room_type
           FROM reservations r JOIN hotels h ON h.id = r.hotel_id
           JOIN room_types rt ON rt.id = r.room_type_id WHERE r.id = $1""", reservation_id)
    if row is None:
        raise HTTPException(404, "reservation not found")
    return to_json(row)


@app.get("/reservations")
async def list_reservations(email: str):
    rows = await State.primary.fetch(
        """SELECT r.*, h.name AS hotel_name, rt.name AS room_type
           FROM reservations r JOIN hotels h ON h.id = r.hotel_id
           JOIN room_types rt ON rt.id = r.room_type_id
           WHERE r.guest_email = $1 ORDER BY r.created_at DESC LIMIT 50""", email.lower())
    return [to_json(r) for r in rows]


@app.post("/reservations/{reservation_id}/cancel")
async def cancel(reservation_id: uuid.UUID):
    return to_json(await reservations.cancel_reservation(State.primary, reservation_id))


# для вкладки «Система»
@app.get("/admin/replication")
async def admin_replication():
    return await queries.replication_status(State.primary, State.replica)


@app.get("/admin/partitions")
async def admin_partitions():
    return await queries.partitions(State.primary)


@app.get("/admin/explain-search", response_class=PlainTextResponse)
async def admin_explain(city: str, check_in: date, check_out: date, guests: int = 1, rooms: int = 1):
    return await queries.explain_search(State.router, city, check_in, check_out, guests, rooms)


@app.get("/admin/outbox")
async def admin_outbox():
    return dict(await State.primary.fetchrow(
        """SELECT count(*) FILTER (WHERE published_at IS NULL) AS pending,
                  count(*) FILTER (WHERE published_at IS NOT NULL) AS published
           FROM outbox"""))


def to_json(row):
    out = {}
    for k, v in dict(row).items():
        if k == "idempotency_key":
            continue
        if isinstance(v, uuid.UUID):
            v = str(v)
        elif hasattr(v, "isoformat"):
            v = v.isoformat()
        out[k] = v
    return out
