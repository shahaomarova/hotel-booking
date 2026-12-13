import logging

log = logging.getLogger("queries")

SEARCH_SQL = """
SELECT h.id            AS hotel_id,
       h.name          AS hotel_name,
       h.city, h.stars, h.address,
       rt.id           AS room_type_id,
       rt.name         AS room_type,
       rt.capacity,
       rt.price_per_night,
       rt.amenities,
       MIN(ri.total_rooms - ri.reserved_rooms)       AS available_rooms,
       rt.price_per_night * ($3::date - $2::date)    AS total_price
FROM hotels h
JOIN room_types rt     ON rt.hotel_id = h.id
JOIN room_inventory ri ON ri.room_type_id = rt.id
                      AND ri.stay_date >= $2 AND ri.stay_date < $3
WHERE h.city = $1
  AND rt.capacity >= $4
GROUP BY h.id, rt.id
HAVING COUNT(*) = ($3::date - $2::date)                -- все ночи открыты
   AND MIN(ri.total_rooms - ri.reserved_rooms) >= $5   -- свободно каждую ночь
ORDER BY total_price, h.stars DESC
LIMIT 50
"""


class ReadRouter:
    # чтение с реплики
    def __init__(self, primary, replica):
        self.primary = primary
        self.replica = replica
        self.last_source = "replica" if replica else "primary"

    async def fetch(self, sql, *args):
        if self.replica is not None:
            try:
                rows = await self.replica.fetch(sql, *args)
                self.last_source = "replica"
                return rows
            except Exception as exc:
                log.warning("replica unavailable: %r", exc)
        self.last_source = "primary"
        return await self.primary.fetch(sql, *args)


async def search(router, city, check_in, check_out, guests, rooms):
    rows = await router.fetch(SEARCH_SQL, city, check_in, check_out, guests, rooms)
    return [dict(r) for r in rows]


async def explain_search(router, city, check_in, check_out, guests, rooms):
    rows = await router.fetch("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + SEARCH_SQL,
                              city, check_in, check_out, guests, rooms)
    return "\n".join(r[0] for r in rows)


async def replication_status(primary, replica):
    result = {
        "primary": [dict(r) for r in await primary.fetch(
            """SELECT application_name, state,
                      pg_wal_lsn_diff(sent_lsn, replay_lsn) AS lag_bytes
               FROM pg_stat_replication""")],
        "primary_wal_lsn": await primary.fetchval("SELECT pg_current_wal_lsn()::text"),
    }
    if replica is None:
        result["replica"] = {"error": "not connected"}
        return result
    try:
        r = await replica.fetchrow(
            "SELECT pg_is_in_recovery() AS in_recovery, pg_last_wal_replay_lsn()::text AS replay_lsn")
        result["replica"] = dict(r)
    except Exception as exc:
        result["replica"] = {"error": repr(exc)}
    return result


async def partitions(primary):
    rows = await primary.fetch(
        """SELECT child.relname AS partition,
                  pg_get_expr(child.relpartbound, child.oid) AS bounds
           FROM pg_inherits i
           JOIN pg_class parent ON parent.oid = i.inhparent
           JOIN pg_class child  ON child.oid  = i.inhrelid
           WHERE parent.relname = 'room_inventory'
           ORDER BY child.relname""")
    return [dict(r) for r in rows]
