import asyncio
import json
import logging

import asyncpg

log = logging.getLogger("db")


async def _init_conn(conn):
    # jsonb как dict
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads,
                              schema="pg_catalog")


async def connect(dsn, name, attempts=30):
    # ждём старта БД
    for i in range(attempts):
        try:
            pool = await asyncpg.create_pool(dsn, min_size=2, max_size=20, init=_init_conn)
            log.info("connected to %s", name)
            return pool
        except Exception as exc:
            log.warning("%s not ready: %r", name, exc)
            await asyncio.sleep(2)
    raise RuntimeError(f"cannot connect to {name}")


def setup_logging():
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("aiokafka").setLevel(logging.WARNING)
