"""Reliability under concurrency: many phones hitting the REAL server (uvicorn, separate process) at the same moment.
Checks for race conditions: double-spending a balance, negative stock, duplicate UPI entries, crashes, corruption."""
import os
import random
import socket
import sqlite3
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx
import pytest

from conftest import BACKEND, PASSWORD, W, make_conn_factory, seed_users

LAUNCH = """
import sys, uvicorn
sys.path.insert(0, {backend!r})
import workshop_server as w
w.RATE_LIMITS.update(api=(10**9, 60), login=(10**9, 60))   # load test: switch the per-IP limits off
uvicorn.run(w.app, host="127.0.0.1", port={port}, log_level="warning", workers=1, ws="none")
"""


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


@pytest.fixture()
def live(tmp_path):
    db = tmp_path / "live.db"
    seed_users(make_conn_factory(db))
    port = free_port()
    env = {**os.environ, "WORKSHOP_DB_PATH": str(db)}
    proc = subprocess.Popen([sys.executable, "-c", LAUNCH.format(backend=str(BACKEND), port=port)], env=env,
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    base = f"http://127.0.0.1:{port}"
    for _ in range(100):
        try:
            if httpx.get(base + "/healthz", timeout=1, trust_env=False).status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(0.1)
    yield base, db
    proc.terminate()
    proc.wait(5)


def client(base, username="owner_a"):
    c = httpx.Client(base_url=base, timeout=30, trust_env=False)
    r = c.post(f"{W}/auth/login", json={"username": username, "password": PASSWORD})
    assert r.status_code == 200, r.text
    return c


def blast(fn, n, workers=25):
    with ThreadPoolExecutor(workers) as pool:
        return list(pool.map(lambda i: fn(i), range(n)))


def test_parallel_payments_cannot_overpay(live):
    """50 phones record ₹1,000 on a ₹10,000 order at the same instant: exactly 10 succeed, balance ends at ₹0, never below."""
    base, db = live
    c = client(base)
    cust = c.post(f"{W}/customers", json={"name": "Race Co"}).json()["item"]
    order = c.post(f"{W}/orders", json={"customer_id": cust["id"], "title": "Race", "total_amount": 10000}).json()["item"]
    clients = [client(base) for _ in range(5)]
    codes = blast(lambda i: clients[i % 5].post(f"{W}/orders/{order['id']}/payments", json={"amount": 1000}).status_code, 50)
    assert codes.count(201) == 10, codes
    assert 500 not in codes
    assert c.get(f"{W}/orders/{order['id']}").json()["item"]["balance_due"] == 0


def test_parallel_stock_use_cannot_go_negative(live):
    """40 parallel 'use 1 unit' requests on 10 units in stock: exactly 10 succeed and stock ends at 0, never negative."""
    base, db = live
    c = client(base)
    m = c.post(f"{W}/materials", json={"name": "Foam", "unit": "sheet", "opening_stock": 10}).json()["item"]
    clients = [client(base) for _ in range(5)]
    codes = blast(lambda i: clients[i % 5].post(f"{W}/materials/{m['id']}/moves", json={"move_type": "use", "quantity": 1}).status_code, 40)
    assert codes.count(201) == 10, codes
    assert 500 not in codes
    stock = c.get(f"{W}/materials").json()["items"][0]["current_stock"]
    assert stock == 0
    moves_sum = sqlite3.connect(db).execute("SELECT SUM(quantity) FROM fw_stock_moves WHERE material_id = ?", (m["id"],)).fetchone()[0]
    assert moves_sum == 0  # history matches stock exactly


def test_parallel_same_utr_logged_once(live):
    """20 parallel payouts with the SAME UPI reference: exactly 1 is saved, the rest get 409, and no crashes (500)."""
    base, db = live
    c = client(base)
    w = c.post(f"{W}/workers", json={"name": "Ramesh"}).json()["id"]
    clients = [client(base) for _ in range(5)]
    codes = blast(lambda i: clients[i % 5].post(f"{W}/payouts", json={"worker_id": w, "amount": 800, "method": "upi", "utr": "777777777777"}).status_code, 20)
    assert codes.count(201) == 1, codes
    assert set(codes) <= {201, 409}, codes


def test_parallel_cancel_same_entry_once(live):
    """10 parallel 'cancel entry' clicks on one payment: exactly 1 succeeds, the rest say 'already cancelled'."""
    base, db = live
    c = client(base)
    cust = c.post(f"{W}/customers", json={"name": "V"}).json()["item"]
    o = c.post(f"{W}/orders", json={"customer_id": cust["id"], "title": "x", "total_amount": 500}).json()["item"]
    c.post(f"{W}/orders/{o['id']}/payments", json={"amount": 100})
    pid = c.get(f"{W}/payments").json()["items"][0]["id"]
    clients = [client(base) for _ in range(5)]
    codes = blast(lambda i: clients[i % 5].post(f"{W}/payments/{pid}/void", json={"reason": f"dup click {i}"}).status_code, 10)
    assert codes.count(200) == 1 and codes.count(409) == 9, codes


def test_parallel_advance_deduction_cannot_exceed_advance(live):
    """15 parallel wage payments each taking back ₹1,000 from a ₹5,000 advance: at most 5 succeed, advance never negative."""
    base, db = live
    c = client(base)
    w = c.post(f"{W}/workers", json={"name": "Suresh"}).json()["id"]
    c.post(f"{W}/payouts", json={"worker_id": w, "amount": 5000, "method": "cash", "purpose": "advance"})
    clients = [client(base) for _ in range(5)]
    codes = blast(lambda i: clients[i % 5].post(f"{W}/payouts", json={"worker_id": w, "amount": 100, "method": "cash", "purpose": "wage", "deduct_advance": 1000}).status_code, 15)
    assert codes.count(201) == 5, codes
    assert c.get(f"{W}/workers").json()["items"][0]["advance_pending"] == 0


def test_mixed_chaos_load_keeps_data_consistent(live):
    """20 users × 40 random actions at once (orders, payments, stock, payouts, reports): zero crashes, DB passes integrity check, every balance and stock adds up."""
    base, db = live
    setup = client(base)
    mats = [setup.post(f"{W}/materials", json={"name": f"M{i}", "opening_stock": 500, "cost_per_unit": 100}).json()["item"]["id"] for i in range(5)]
    custs = [setup.post(f"{W}/customers", json={"name": f"C{i}"}).json()["item"]["id"] for i in range(5)]
    orders = [setup.post(f"{W}/orders", json={"customer_id": custs[i], "title": f"O{i}", "total_amount": 100000}).json()["item"]["id"] for i in range(5)]
    workers = [setup.post(f"{W}/workers", json={"name": f"W{i}"}).json()["id"] for i in range(5)]
    users = [client(base, "owner_a" if i % 2 else "staff_a") for i in range(20)]
    errors = []

    def user_session(u):
        rnd = random.Random(u)
        c = users[u]
        for _ in range(40):
            action = rnd.choice(["pay", "use", "buy", "payout", "summary", "report", "list"])
            if action == "pay":
                r = c.post(f"{W}/orders/{rnd.choice(orders)}/payments", json={"amount": rnd.randint(1, 3000)})
            elif action == "use":
                r = c.post(f"{W}/materials/{rnd.choice(mats)}/moves", json={"move_type": "use", "quantity": rnd.randint(1, 20)})
            elif action == "buy":
                r = c.post(f"{W}/materials/{rnd.choice(mats)}/moves", json={"move_type": "purchase", "quantity": rnd.randint(1, 20), "unit_cost": rnd.randint(90, 130)})
            elif action == "payout":
                r = c.post(f"{W}/payouts", json={"worker_id": rnd.choice(workers), "amount": rnd.randint(100, 900), "method": "cash", "bill_no": f"B{u}-{rnd.random()}"[:40], "bill_shop": "S"})
            elif action == "summary":
                r = c.get(f"{W}/summary")
            elif action == "report":
                r = c.get(f"{W}/reports/weekly")
            else:
                r = c.get(f"{W}/payouts")
            if r.status_code >= 500:
                errors.append((action, r.status_code, r.text[:200]))
        return True

    blast(user_session, 20, workers=20)
    assert errors == [], errors[:5]
    conn = sqlite3.connect(db)
    assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    for mid in mats:
        stock, moved = conn.execute("SELECT current_stock, (SELECT SUM(quantity) FROM fw_stock_moves WHERE material_id = m.id) FROM fw_materials m WHERE id = ?", (mid,)).fetchone()
        assert stock >= 0 and abs(stock - moved) < 1e-6
    for oid in orders:
        total, paid = conn.execute("SELECT total_paise, (SELECT COALESCE(SUM(amount_paise),0) FROM fw_payments WHERE order_id = o.id AND voided_at IS NULL) FROM fw_orders o WHERE id = ?", (oid,)).fetchone()
        assert paid <= total


def test_parallel_logins_no_crash(live):
    """30 people logging in at the same moment: all succeed, no 'database locked' crashes."""
    base, db = live
    codes = blast(lambda i: httpx.post(base + f"{W}/auth/login", json={"username": "owner_a", "password": PASSWORD}, timeout=60, trust_env=False).status_code, 30, workers=30)
    assert codes == [200] * 30, codes
