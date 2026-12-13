import uuid
from datetime import timedelta

import asyncpg

from hotelcommon.avro_codec import RESERVATION_SCHEMA
from hotelcommon.messaging import TOPIC_RESERVATIONS, add_to_outbox, new_event_id, now_utc

from .config import RESERVATION_TTL_SECONDS


class BookingError(Exception):
    def __init__(self, message, status_code=409):
        super().__init__(message)
        self.status_code = status_code


async def emit(conn, r, event_type, reason=None, hotel_name=None):
    event = {
        "event_id": new_event_id(),
        "event_type": event_type,
        "occurred_at": now_utc(),
        "reservation_id": str(r["id"]),
        "hotel_id": r["hotel_id"],
        "room_type_id": r["room_type_id"],
        "check_in": r["check_in"],
        "check_out": r["check_out"],
        "rooms": r["rooms"],
        "total_price": r["total_price"],
        "guest_name": r["guest_name"],
        "guest_email": r["guest_email"],
        "hotel_name": hotel_name,
        "reason": reason,
    }
    await add_to_outbox(conn, TOPIC_RESERVATIONS, str(r["id"]), event, RESERVATION_SCHEMA)


async def find_by_key(pool, key):
    row = await pool.fetchrow("SELECT * FROM reservations WHERE idempotency_key = $1", key)
    return dict(row) if row else None


async def create_reservation(pool, req, key):
    # (бронь, создана?)
    existing = await find_by_key(pool, key)
    if existing:
        return existing, False
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                row = await _create(conn, req, key)
        return dict(row), True
    except asyncpg.UniqueViolationError:
        # параллельный повтор
        return await find_by_key(pool, key), False


async def _create(conn, req, key):
    rt = await conn.fetchrow(
        """SELECT rt.price_per_night, h.name AS hotel_name
           FROM room_types rt JOIN hotels h ON h.id = rt.hotel_id
           WHERE rt.id = $1 AND rt.hotel_id = $2""", req.room_type_id, req.hotel_id)
    if rt is None:
        raise BookingError("room type not found", 404)

    # блокируем ночи
    rows = await conn.fetch(
        """SELECT stay_date, total_rooms - reserved_rooms AS free
           FROM room_inventory
           WHERE room_type_id = $1 AND stay_date >= $2 AND stay_date < $3
           ORDER BY stay_date
           FOR UPDATE""", req.room_type_id, req.check_in, req.check_out)
    if len(rows) != req.nights:
        raise BookingError("inventory for these dates is not open")
    full = [str(r["stay_date"]) for r in rows if r["free"] < req.rooms]
    if full:
        raise BookingError(f"no rooms available on {', '.join(full)}")
    await conn.execute(
        """UPDATE room_inventory SET reserved_rooms = reserved_rooms + $4
           WHERE room_type_id = $1 AND stay_date >= $2 AND stay_date < $3""",
        req.room_type_id, req.check_in, req.check_out, req.rooms)

    row = await conn.fetchrow(
        """INSERT INTO reservations (id, hotel_id, room_type_id, guest_name, guest_email,
                                     check_in, check_out, rooms, total_price, idempotency_key,
                                     expires_at)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
           RETURNING *""",
        uuid.uuid4(), req.hotel_id, req.room_type_id, req.guest_name, req.guest_email,
        req.check_in, req.check_out, req.rooms, rt["price_per_night"] * req.nights * req.rooms,
        key, now_utc() + timedelta(seconds=RESERVATION_TTL_SECONDS))
    await emit(conn, row, "RESERVATION_CREATED", hotel_name=rt["hotel_name"])
    return row


async def release_rooms(conn, r):
    await conn.execute(
        """UPDATE room_inventory SET reserved_rooms = reserved_rooms - $4
           WHERE room_type_id = $1 AND stay_date >= $2 AND stay_date < $3""",
        r["room_type_id"], r["check_in"], r["check_out"], r["rooms"])


async def cancel_reservation(pool, reservation_id):
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                """UPDATE reservations SET status='CANCELLED', status_reason='cancelled by guest',
                          updated_at=now()
                   WHERE id=$1 AND status IN ('PENDING', 'CONFIRMED') RETURNING *""",
                reservation_id)
            if row is None:
                raise BookingError("reservation not found or already closed")
            await release_rooms(conn, row)
            await emit(conn, row, "RESERVATION_CANCELLED", reason="cancelled by guest")
            return dict(row)


async def on_payment_succeeded(conn, reservation_id):
    # только из PENDING
    row = await conn.fetchrow(
        """UPDATE reservations SET status='CONFIRMED', status_reason=NULL, updated_at=now()
           WHERE id=$1 AND status='PENDING' RETURNING *""", uuid.UUID(reservation_id))
    if row:
        await emit(conn, row, "RESERVATION_CONFIRMED")
        return "confirmed"
    cur = await conn.fetchrow("SELECT * FROM reservations WHERE id=$1", uuid.UUID(reservation_id))
    if cur and cur["status"] in ("CANCELLED", "EXPIRED"):
        # поздняя оплата
        await emit(conn, cur, "REFUND_REQUESTED", reason=f"payment for {cur['status']} reservation")
        return "refund_requested"
    return "ignored"


async def on_payment_failed(conn, reservation_id, reason):
    # компенсация
    row = await conn.fetchrow(
        """UPDATE reservations SET status='CANCELLED', status_reason=$2, updated_at=now()
           WHERE id=$1 AND status='PENDING' RETURNING *""",
        uuid.UUID(reservation_id), f"payment failed: {reason}")
    if not row:
        return "ignored"
    await release_rooms(conn, row)
    await emit(conn, row, "RESERVATION_CANCELLED", reason=f"payment failed: {reason}")
    return "cancelled"


async def expire_pending(pool):
    # неоплаченные → EXPIRED
    async with pool.acquire() as conn:
        async with conn.transaction():
            rows = await conn.fetch(
                """UPDATE reservations SET status='EXPIRED', status_reason='payment timeout',
                          updated_at=now()
                   WHERE id IN (SELECT id FROM reservations
                                WHERE status='PENDING' AND expires_at < now()
                                LIMIT 100 FOR UPDATE SKIP LOCKED)
                   RETURNING *""")
            for row in rows:
                await release_rooms(conn, row)
                await emit(conn, row, "RESERVATION_EXPIRED", reason="payment timeout")
            return len(rows)
