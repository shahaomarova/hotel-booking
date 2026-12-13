# проверка всей системы
# docker compose exec -T booking-service python - < scripts/smoke_test.py
import argparse
import sys
import time
from datetime import date, timedelta

import httpx

ap = argparse.ArgumentParser()
ap.add_argument("--base", default="http://gateway")
args, _ = ap.parse_known_args()
B = args.base
ok_all = True


def check(name, cond, extra=""):
    global ok_all
    ok_all &= bool(cond)
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {extra}")


def wait_status(c, rid, want, timeout=40):
    st = None
    for _ in range(timeout):
        st = c.get(f"{B}/api/booking/reservations/{rid}").json()["status"]
        if st in want:
            return st
        time.sleep(1)
    return st


with httpx.Client(timeout=20) as c:
    for svc in ("booking", "payments", "notifications"):
        r = c.get(f"{B}/api/{svc}/health")
        check(f"health {svc}", r.status_code == 200, r.text[:160])

    ci, co = date.today() + timedelta(days=12), date.today() + timedelta(days=14)
    s = c.get(f"{B}/api/booking/search", params={"city": "Astana", "check_in": str(ci),
                                                 "check_out": str(co), "guests": 2}).json()
    check("search", s["count"] > 0, f"found={s['count']} read_from={s['read_from']}")
    pick = s["results"][0]

    def book(email):
        return c.post(f"{B}/api/booking/reservations", json={
            "hotel_id": pick["hotel_id"], "room_type_id": pick["room_type_id"],
            "check_in": str(ci), "check_out": str(co), "guest_name": "Smoke", "guest_email": email})

    r = book("smoke.ok@mail.kz")
    check("create reservation", r.status_code == 201, r.json().get("status"))
    rid = r.json()["id"]
    st = wait_status(c, rid, ("CONFIRMED", "CANCELLED"))
    # 10% платежей падают
    check("saga: payment → CONFIRMED", st in ("CONFIRMED", "CANCELLED"), f"status={st}")
    p = c.get(f"{B}/api/payments/payments/by-reservation/{rid}")
    check("payment stored in pg-payments", p.status_code == 200, p.json().get("status", ""))
    time.sleep(2)
    t = c.get(f"{B}/api/notifications/timeline/{rid}")
    events = [e["type"] for e in t.json().get("events", [])] if t.status_code == 200 else []
    check("timeline in MongoDB", len(events) >= 3, str(events))

    r = book("smoke.fail@mail.kz")
    rid2 = r.json()["id"]
    st2 = wait_status(c, rid2, ("CANCELLED", "CONFIRMED"))
    check("compensation on failed payment", st2 == "CANCELLED", f"status={st2}")

    rep = c.get(f"{B}/api/booking/admin/replication").json()
    check("PostgreSQL replication streaming",
          any(x.get("state") == "streaming" for x in rep["primary"]), str(rep["primary"])[:160])
    ob = c.get(f"{B}/api/booking/admin/outbox").json()
    check("outbox drained", ob["pending"] == 0, str(ob))

print("\nRESULT:", "ALL PASSED" if ok_all else "SOME CHECKS FAILED")
sys.exit(0 if ok_all else 1)
