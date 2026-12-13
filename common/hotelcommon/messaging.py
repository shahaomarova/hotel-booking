import asyncio
import logging
import os
import uuid
from datetime import datetime, timezone

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from . import avro_codec

log = logging.getLogger("messaging")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka1:9092,kafka2:9092,kafka3:9092")

TOPIC_RESERVATIONS = "reservations.events"
TOPIC_PAYMENTS = "payments.events"


def now_utc():
    return datetime.now(timezone.utc)


def new_event_id():
    return str(uuid.uuid4())


async def stop_quietly(client):
    try:
        await client.stop()
    except Exception:
        pass


async def add_to_outbox(conn, topic, key, event, schema):
    # внутри транзакции
    await conn.execute(
        "INSERT INTO outbox (topic, msg_key, payload) VALUES ($1, $2, $3)",
        topic, key, avro_codec.encode(event, schema))


async def run_outbox_relay(pool):
    # outbox → Kafka
    producer = None
    while True:
        try:
            if producer is None:
                producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP,
                                            acks="all", enable_idempotence=True)
                await producer.start()
                log.info("outbox relay connected")
            async with pool.acquire() as conn:
                async with conn.transaction():
                    rows = await conn.fetch(
                        """SELECT id, topic, msg_key, payload FROM outbox
                           WHERE published_at IS NULL
                           ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED""")
                    for r in rows:
                        await producer.send_and_wait(r["topic"], value=bytes(r["payload"]),
                                                     key=r["msg_key"].encode())
                    if rows:
                        await conn.execute(
                            "UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])",
                            [r["id"] for r in rows])
            if not rows:
                await asyncio.sleep(0.3)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            log.warning("outbox relay error: %r", exc)
            if producer is not None:
                await stop_quietly(producer)
                producer = None
            await asyncio.sleep(3)
    if producer is not None:
        await producer.stop()


async def run_consumer(topics, group_id, handler, schemas):
    # коммит после обработки
    while True:
        consumer = AIOKafkaConsumer(*topics, bootstrap_servers=KAFKA_BOOTSTRAP,
                                    group_id=group_id, enable_auto_commit=False,
                                    auto_offset_reset="earliest")
        try:
            await consumer.start()
            log.info("consumer %s started", group_id)
            async for msg in consumer:
                event = avro_codec.decode(msg.value, schemas[msg.topic])
                await handler(event, msg)
                await consumer.commit()
        except asyncio.CancelledError:
            await consumer.stop()
            break
        except Exception as exc:
            # повтор с offset
            log.warning("consumer %s error: %r", group_id, exc)
            await stop_quietly(consumer)
            await asyncio.sleep(3)
