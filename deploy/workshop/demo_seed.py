"""Build a DEMO database: 'Sharma Furniture & Interiors', Ludhiana — about 4 weeks of realistic activity ending today.
Uses the same engine as the 13-week test simulation (tests/workshop/test_ws_simulation.py), through the real API.
All names and numbers are made up.

  cd cloud-backend && python ../deploy/workshop/demo_seed.py ../demo/sharma-demo.db

Needs pytest installed (the simulation lives in the test folder).
"""
import importlib
import random
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve()
BACKEND = HERE.parents[2] / "cloud-backend"
sys.path.insert(0, str(BACKEND))
sys.path.insert(0, str(BACKEND / "tests" / "workshop"))

OWNER = ("rajesh", "Teak-Shelf-Lamp-2026")
STAFF = ("pooja", "Blue-Ledger-Kite-48")
SUPERVISOR = ("vikram", "Saw-Dust-Monsoon-77")


def main(out: str) -> None:
    out_path = Path(out).resolve()
    if out_path.exists():
        raise SystemExit(f"{out_path} already exists; delete it first to rebuild the demo.")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    import os
    os.environ["WORKSHOP_DB_PATH"] = str(out_path)
    os.environ.pop("WORKSHOP_STATIC_DIR", None)
    import workshop_server
    importlib.reload(workshop_server)
    workshop_server.RATE_LIMITS.update(api=(10**9, 60), login=(10**9, 60))
    from routes import workshop_auth
    from routes import workshop_routes as wr
    import test_ws_simulation as sim_mod

    today = wr.ist_today()
    last_saturday = today - timedelta(days=(today.weekday() - 5) % 7)
    sim_mod.WEEKS = 4
    sim_mod.START = last_saturday - timedelta(days=5 + 7 * (sim_mod.WEEKS - 1))
    sim_mod.OWNER_PW, sim_mod.STAFF_PW, sim_mod.SUP_PW = OWNER[1], STAFF[1], SUPERVISOR[1]

    conn = workshop_server.get_conn()
    wr.ensure_workshop_schema(conn)
    conn.execute("INSERT INTO fw_users (business_id, username, display_name, password_hash, role, created_at) VALUES ('sharma-furniture', ?, 'Rajesh Sharma', ?, 'owner', ?)",
                 (OWNER[0], workshop_auth.hash_password(OWNER[1]), datetime.now(timezone.utc).isoformat()))
    conn.commit()
    conn.close()

    s = sim_mod.Sim(workshop_server.app, random.Random(2026))
    real = (wr.ist_today, wr._now, workshop_auth._utcnow)
    wr.ist_today = lambda: s.day
    wr._now = lambda: f"{s.day.isoformat()}T06:30:00+00:00"
    workshop_auth._utcnow = lambda: datetime(s.day.year, s.day.month, s.day.day, 6, 30, tzinfo=timezone.utc)
    try:
        s.run()
        # the days after last Saturday, up to today
        d = last_saturday + timedelta(days=2)
        while d <= today:
            s.day = d
            s.relogin()
            if s.rnd.random() < 0.6:
                s.new_order()
            s.daily_attendance()
            s.use_materials()
            s.restock()
            s.deliveries_and_collections()
            d += timedelta(days=1)
        s.day = today
        # things worth showing in a demo, today
        ply = next(m for m, x in s.s.materials.items() if x["name"] == "BWP ply 19mm")
        stock = s.s.materials[ply]["stock"]
        s.call(s.vikram, "POST", f"/materials/{ply}/moves", {"move_type": "adjust", "quantity": float(max(stock - 2, 0)), "note": "count"})
        teak = next(m for m, x in s.s.materials.items() if x["name"] == "Teak plank")
        cost = s.s.materials[teak]["cost"]
        s.call(s.pooja, "POST", f"/materials/{teak}/moves", {"move_type": "purchase", "quantity": 6, "unit_cost": round(cost * 1.28 / 100, 2),
                                                             "shop_payment": {"amount": round(6 * cost * 1.28 / 100, 2), "method": "cash", "bill_no": "GT-5521", "shop": "Gupta Timber"}})
        wid = next(w for w, x in s.s.workers.items() if x["active"] and x["trade"] == "helper")
        s.call(s.pooja, "POST", "/payouts", {"worker_id": wid, "amount": 2500, "method": "cash", "purpose": "advance", "note": "asked for advance"})
        typo = s.call(s.pooja, "POST", "/payouts", {"worker_id": wid, "amount": 60000, "method": "cash", "purpose": "wage", "note": "weekly wage"}).json()["item"]["id"]
        s.call(s.owner, "POST", f"/payouts/{typo}/void", {"reason": "typed 60000 instead of 600"})
        s.call(s.pooja, "POST", "/payouts", {"worker_id": wid, "amount": 600, "method": "cash", "purpose": "wage", "note": "weekly wage"})
    finally:
        wr.ist_today, wr._now, workshop_auth._utcnow = real
    c = s.log["counts"]
    print(f"Demo database ready: {out_path}")
    print(f"  {c['workers']} workers, {c['materials']} materials, {c['orders']} orders, {c['customer_payments']} customer payments, {c['payouts']} payouts")
    print(f"  Logins -> owner: {OWNER[0]} / {OWNER[1]}   staff: {STAFF[0]} / {STAFF[1]}   supervisor: {SUPERVISOR[0]} / {SUPERVISOR[1]}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else str(HERE.parents[2] / "demo" / "sharma-demo.db"))
