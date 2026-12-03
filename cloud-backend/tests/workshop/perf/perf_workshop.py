"""Performance & load test for the Workshop server (run by hand, not part of pytest).

  python perf_workshop.py --backend /path/to/cloud-backend --out results.json

1. Builds a big database: one business with ~5 years of heavy use + 20 other businesses (noise).
2. Starts the real server (1 uvicorn worker, like production) and measures each endpoint alone (latency p50/p95/p99).
3. Load: 10 / 25 / 50 simultaneous users for 20 s each, 70% reads / 30% writes. Records throughput, latency, errors, memory.
"""
import argparse
import json
import os
import random
import socket
import sqlite3
import statistics
import subprocess
import sys
import threading
import time
from datetime import date, timedelta

import httpx

W = "/api/v1/workshop"
PW = "Perf-Owner-Pass-1"


def pct(values, q):
    v = sorted(values)
    return round(v[min(len(v) - 1, int(q * len(v)))] * 1000, 1) if v else None


def build_db(backend, db_path, seed=7):
    sys.path.insert(0, backend)
    from routes.workshop_auth import hash_password
    from routes.workshop_routes import ensure_workshop_schema
    rnd = random.Random(seed)
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    ensure_workshop_schema(conn)
    today = date.today()
    start = today - timedelta(days=5 * 365)
    sizes = {}

    def biz(bid, scale):
        conn.execute("INSERT INTO fw_users (business_id, username, display_name, password_hash, role, created_at) VALUES (?, ?, ?, ?, 'owner', 'x')",
                     (bid, f"owner_{bid}", bid, hash_password(PW)))
        mats = []
        for i in range(int(80 * scale) or 5):
            cur = conn.execute("INSERT INTO fw_materials (business_id, name, category, unit, current_stock, min_stock, cost_per_unit_paise, created_at, updated_at) VALUES (?, ?, 'wood', 'cft', ?, 10, ?, 'x', 'x')",
                               (bid, f"Mat {i}", rnd.randint(0, 500), rnd.randint(1000, 400000)))
            mats.append(cur.lastrowid)
        custs = [conn.execute("INSERT INTO fw_customers (business_id, name, created_at) VALUES (?, ?, 'x')", (bid, f"Cust {i}")).lastrowid for i in range(int(400 * scale) or 5)]
        workers = [conn.execute("INSERT INTO fw_workers (business_id, name, trade, pay_type, rate_paise, created_at) VALUES (?, ?, 'carpenter', 'daily', 90000, 'x')", (bid, f"W {i}")).lastrowid for i in range(int(60 * scale) or 5)]
        orders = []
        for i in range(int(3000 * scale)):
            d = start + timedelta(days=rnd.randint(0, 5 * 365))
            orders.append(conn.execute("INSERT INTO fw_orders (business_id, customer_id, title, total_paise, status, due_date, created_at, updated_at) VALUES (?, ?, 'Order', ?, ?, ?, ?, 'x')",
                                       (bid, rnd.choice(custs), rnd.randint(10_000, 900_000) * 100, rnd.choice(["confirmed", "delivered", "delivered", "quote"]), (d + timedelta(days=30)).isoformat(), d.isoformat() + "T06:00:00+00:00")).lastrowid)
        conn.executemany("INSERT INTO fw_payments (business_id, order_id, amount_paise, method, paid_on, created_at) VALUES (?, ?, ?, ?, ?, 'x')",
                         [(bid, rnd.choice(orders), rnd.randint(1000, 50000) * 100, rnd.choice(["upi", "cash", "bank"]), (start + timedelta(days=rnd.randint(0, 5 * 365))).isoformat()) for _ in range(int(15000 * scale))])
        conn.executemany("INSERT INTO fw_payouts (business_id, worker_id, amount_paise, purpose, method, utr, paid_on, created_at) VALUES (?, ?, ?, ?, 'upi', ?, ?, 'x')",
                         [(bid, rnd.choice(workers), rnd.randint(500, 9000) * 100, rnd.choice(["wage", "wage", "advance", "material"]), f"{bid[:3]}{i:012d}"[-12:] if False else None, (start + timedelta(days=rnd.randint(0, 5 * 365))).isoformat()) for i in range(int(60000 * scale))])
        conn.executemany("INSERT INTO fw_stock_moves (business_id, material_id, move_type, quantity, unit_cost_paise, created_at, moved_on) VALUES (?, ?, ?, ?, ?, 'x', ?)",
                         [(bid, rnd.choice(mats), rnd.choice(["purchase", "use", "use"]), rnd.randint(-20, 40), rnd.randint(1000, 400000), (start + timedelta(days=rnd.randint(0, 5 * 365))).isoformat()) for _ in range(int(100000 * scale))])
        sizes[bid] = {"orders": len(orders), "payments": int(15000 * scale), "payouts": int(60000 * scale), "stock_moves": int(100000 * scale)}

    biz("perf-main", 1.0)
    for n in range(20):
        biz(f"noise-{n:02d}", 0.15)
    conn.commit()
    conn.close()
    return sizes, os.path.getsize(db_path)


LAUNCH = """
import sys, uvicorn
sys.path.insert(0, {backend!r})
import workshop_server as w
w.RATE_LIMITS.update(api=(10**9, 60), login=(10**9, 60))
uvicorn.run(w.app, host="127.0.0.1", port={port}, log_level="warning", workers=1, ws="none")
"""


def start_server(backend, db_path):
    s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]; s.close()
    proc = subprocess.Popen([sys.executable, "-c", LAUNCH.format(backend=backend, port=port)], env={**os.environ, "WORKSHOP_DB_PATH": db_path},
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    base = f"http://127.0.0.1:{port}"
    for _ in range(150):
        try:
            if httpx.get(base + "/healthz", timeout=1, trust_env=False).status_code == 200:
                return proc, base
        except httpx.HTTPError:
            time.sleep(0.1)
    raise RuntimeError("server did not start")


def rss_mb(pid):
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmRSS"):
                return round(int(line.split()[1]) / 1024, 1)
    except OSError:
        return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--backend", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--db", default="/tmp/perf-workshop.db")
    ap.add_argument("--duration", type=int, default=20)
    a = ap.parse_args()
    for f in [a.db, a.db + "-wal", a.db + "-shm"]:
        if os.path.exists(f):
            os.remove(f)
    t0 = time.time()
    sizes, db_bytes = build_db(a.backend, a.db)
    result = {"dataset": {"businesses": len(sizes), "main_business": sizes["perf-main"], "db_size_mb": round(db_bytes / 1e6, 1),
                          "total_rows_payouts": sum(s["payouts"] for s in sizes.values()), "total_rows_moves": sum(s["stock_moves"] for s in sizes.values()),
                          "build_seconds": round(time.time() - t0, 1)}}
    proc, base = start_server(a.backend, a.db)
    try:
        c = httpx.Client(base_url=base, timeout=60, trust_env=False)
        t = time.perf_counter()
        r = c.post(f"{W}/auth/login", json={"username": "owner_perf-main", "password": PW})
        login_ms = (time.perf_counter() - t) * 1000
        assert r.status_code == 200, r.text
        month = date.today().isoformat()[:7]
        endpoints = [("GET /summary (home screen)", "GET", "/summary", None), ("GET /reports/weekly", "GET", "/reports/weekly", None),
                     ("GET /materials", "GET", "/materials", None), ("GET /orders?only_due=true", "GET", "/orders", {"only_due": "true"}),
                     ("GET /payouts (latest 100)", "GET", "/payouts", {"limit": 100}), ("GET /payments (latest 100)", "GET", "/payments", {"limit": 100}),
                     ("GET /workers", "GET", "/workers", None), ("GET /export.csv (1 month)", "GET", "/export.csv", {"month": month})]
        single = []
        for name, m, path, params in endpoints:
            times, codes = [], []
            for _ in range(30):
                t = time.perf_counter()
                rr = c.request(m, W + path, params=params)
                times.append(time.perf_counter() - t)
                codes.append(rr.status_code)
            single.append({"endpoint": name, "runs": 30, "p50_ms": pct(times, .5), "p95_ms": pct(times, .95), "p99_ms": pct(times, .99), "max_ms": round(max(times) * 1000, 1), "errors": sum(1 for x in codes if x >= 400)})
        oid = c.get(f"{W}/orders", params={"only_due": "true"}).json()["items"][0]["id"]
        mid = c.get(f"{W}/materials").json()["items"][0]["id"]
        wid = c.get(f"{W}/workers").json()["items"][0]["id"]
        for name, path, body in [("POST payment", f"/orders/{oid}/payments", {"amount": 1}), ("POST stock purchase", f"/materials/{mid}/moves", {"move_type": "purchase", "quantity": 1}),
                                 ("POST payout (cash)", "/payouts", {"worker_id": wid, "amount": 1, "method": "cash"})]:
            times = []
            for _ in range(30):
                t = time.perf_counter()
                c.post(W + path, json=body)
                times.append(time.perf_counter() - t)
            single.append({"endpoint": name, "runs": 30, "p50_ms": pct(times, .5), "p95_ms": pct(times, .95), "p99_ms": pct(times, .99), "max_ms": round(max(times) * 1000, 1), "errors": 0})
        single.append({"endpoint": "POST login (PBKDF2 310k)", "runs": 1, "p50_ms": round(login_ms, 1), "p95_ms": round(login_ms, 1), "p99_ms": round(login_ms, 1), "max_ms": round(login_ms, 1), "errors": 0})
        result["single_user"] = single

        load = []
        token = r.json()["token"]
        for users in (10, 25, 50):
            stop = time.time() + a.duration
            lat, errs, lock = [], [], threading.Lock()

            def user(u):
                rnd = random.Random(u)
                cl = httpx.Client(base_url=base, timeout=60, trust_env=False, headers={"Authorization": f"Bearer {token}"})
                while time.time() < stop:
                    roll = rnd.random()
                    t = time.perf_counter()
                    if roll < 0.35:
                        rr = cl.get(f"{W}/summary")
                    elif roll < 0.5:
                        rr = cl.get(f"{W}/materials")
                    elif roll < 0.6:
                        rr = cl.get(f"{W}/payouts", params={"limit": 20})
                    elif roll < 0.7:
                        rr = cl.get(f"{W}/reports/weekly")
                    elif roll < 0.8:
                        rr = cl.post(f"{W}/orders/{oid}/payments", json={"amount": 1})
                    elif roll < 0.9:
                        rr = cl.post(f"{W}/materials/{mid}/moves", json={"move_type": "purchase", "quantity": 1})
                    else:
                        rr = cl.post(f"{W}/payouts", json={"worker_id": wid, "amount": 1, "method": "cash"})
                    dt = time.perf_counter() - t
                    with lock:
                        lat.append(dt)
                        if rr.status_code >= 500 or (rr.status_code >= 400 and rr.status_code not in (409, 422)):
                            errs.append(rr.status_code)

            ths = [threading.Thread(target=user, args=(i,)) for i in range(users)]
            t_start = time.time()
            [x.start() for x in ths]
            [x.join() for x in ths]
            elapsed = time.time() - t_start
            load.append({"users": users, "seconds": round(elapsed, 1), "requests": len(lat), "throughput_rps": round(len(lat) / elapsed, 1),
                         "p50_ms": pct(lat, .5), "p95_ms": pct(lat, .95), "p99_ms": pct(lat, .99), "max_ms": round(max(lat) * 1000, 1),
                         "errors": len(errs), "error_rate_pct": round(100 * len(errs) / max(1, len(lat)), 2), "server_rss_mb": rss_mb(proc.pid)})
        result["load"] = load
        conn = sqlite3.connect(a.db)
        result["integrity_after_load"] = conn.execute("PRAGMA integrity_check").fetchone()[0]
        result["server_rss_mb_end"] = rss_mb(proc.pid)
    finally:
        proc.terminate()
        proc.wait(10)
    json.dump(result, open(a.out, "w"), indent=1)
    print(json.dumps(result, indent=1))


if __name__ == "__main__":
    main()
