# гонка за номер
# python scripts/race_test.py
import argparse
import asyncio
import collections
import random
from datetime import date, timedelta

import httpx

ap = argparse.ArgumentParser()
ap.add_argument("--base-url", default="http://localhost:8080/api/booking")
ap.add_argument("--requests", type=int, default=30)
args = ap.parse_args()

# всего 5 номеров
check_in = date.today() + timedelta(days=random.randint(10, 140))
check_out = check_in + timedelta(days=2)


async def main():
    async with httpx.AsyncClient(base_url=args.base_url, timeout=60) as client:
        async def book(i):
            r = await client.post("/reservations", json={
                "hotel_id": 1, "room_type_id": 1, "rooms": 1,
                "check_in": str(check_in), "check_out": str(check_out),
                "guest_name": f"Guest {i}", "guest_email": f"guest{i}@example.com"})
            return r.status_code

        codes = await asyncio.gather(*(book(i) for i in range(args.requests)))
        stats = collections.Counter(codes)
        print(f"{args.requests} запросов на {check_in} → {check_out}")
        print(f"201 (бронь создана): {stats.get(201, 0)}")
        print(f"409 (мест нет):      {stats.get(409, 0)}")
        print("OK" if stats.get(201, 0) == 5 else "ОШИБКА: должно быть 5")


asyncio.run(main())
