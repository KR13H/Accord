"""Tests for the furniture workshop module (login, stock, money, workers, report).
Runs on its own small app and a temp database, so it never touches ledger.db or main.py."""
import sqlite3
from datetime import timedelta

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from routes import workshop_auth
from routes.workshop_routes import create_workshop_router, ensure_workshop_schema, ist_today

W = "/api/v1/workshop"


@pytest.fixture()
def app_db(tmp_path, monkeypatch):
    monkeypatch.setattr(workshop_auth, "PBKDF2_ROUNDS", 1000)  # fast tests; real value stays 310k
    db = tmp_path / "workshop.db"

    def get_conn():
        conn = sqlite3.connect(db)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON;")
        return conn

    conn = get_conn()
    ensure_workshop_schema(conn)
    for bid, user, role in [("shop-a", "owner_a", "owner"), ("shop-b", "owner_b", "owner"), ("shop-a", "staff_a", "staff")]:
        conn.execute(
            "INSERT INTO fw_users (business_id, username, display_name, password_hash, role, created_at) VALUES (?, ?, ?, ?, ?, 'x')",
            (bid, user, user, workshop_auth.hash_password("correct-horse-1"), role),
        )
    conn.commit()
    conn.close()
    app = FastAPI()
    app.include_router(create_workshop_router(get_conn))
    return app


def login(app, username="owner_a"):
    c = TestClient(app)
    r = c.post(f"{W}/auth/login", json={"username": username, "password": "correct-horse-1"})
    assert r.status_code == 200, r.text
    return c


@pytest.fixture()
def client(app_db):
    return login(app_db)


def make_material(client, **kw):
    body = {"name": "Teak plank", "category": "wood", "unit": "cft", "opening_stock": 10, "min_stock": 4, "cost_per_unit": 2500}
    body.update(kw)
    r = client.post(f"{W}/materials", json=body)
    assert r.status_code == 201, r.text
    return r.json()["item"]


def make_order(client, total=10000, **kw):
    c = client.post(f"{W}/customers", json={"name": kw.pop("customer", "Sharma Interiors")}).json()["item"]
    body = {"customer_id": c["id"], "title": "12 dining chairs", "total_amount": total}
    body.update(kw)
    r = client.post(f"{W}/orders", json=body)
    assert r.status_code == 201, r.text
    return r.json()["item"]


def make_worker(client, **kw):
    body = {"name": "Ramesh", "trade": "carpenter", "pay_type": "daily", "rate": 800}
    body.update(kw)
    return client.post(f"{W}/workers", json=body).json()["id"]


# ---------------------------------------------------------------- security
def test_everything_needs_login(app_db):
    c = TestClient(app_db)
    for path in ["/materials", "/orders", "/summary", "/workers", "/payouts", "/reports/weekly"]:
        assert c.get(W + path).status_code == 401, path


def test_cookie_is_httponly_and_strict(app_db):
    r = TestClient(app_db).post(f"{W}/auth/login", json={"username": "owner_a", "password": "correct-horse-1"})
    cookie = r.headers["set-cookie"].lower()
    assert "httponly" in cookie and "samesite=strict" in cookie


def test_wrong_password_and_lockout(app_db):
    c = TestClient(app_db)
    for _ in range(5):
        assert c.post(f"{W}/auth/login", json={"username": "owner_a", "password": "nope"}).status_code == 401
    r = c.post(f"{W}/auth/login", json={"username": "owner_a", "password": "correct-horse-1"})
    assert r.status_code == 429


def test_logout_kills_session(client):
    assert client.get(f"{W}/auth/me").status_code == 200
    client.post(f"{W}/auth/logout")
    assert client.get(f"{W}/auth/me").status_code == 401


def test_businesses_cannot_see_each_other(app_db):
    a, b = login(app_db, "owner_a"), login(app_db, "owner_b")
    m = make_material(a)
    assert b.get(f"{W}/materials").json()["count"] == 0
    assert b.post(f"{W}/materials/{m['id']}/moves", json={"move_type": "use", "quantity": 1}).status_code == 404
    o = make_order(a)
    assert b.get(f"{W}/orders/{o['id']}").status_code == 404
    assert b.post(f"{W}/orders/{o['id']}/payments", json={"amount": 1}).status_code == 404


def test_setup_switched_off_without_code(app_db, monkeypatch):
    monkeypatch.delenv("WORKSHOP_SETUP_CODE", raising=False)
    r = TestClient(app_db).post(f"{W}/auth/setup", json={"setup_code": "x", "business_id": "new", "username": "abc", "display_name": "A", "password": "0123456789"})
    assert r.status_code == 403


def test_only_owner_adds_users(app_db):
    staff = login(app_db, "staff_a")
    r = staff.post(f"{W}/auth/users", json={"username": "newguy", "display_name": "N", "password": "0123456789x"})
    assert r.status_code == 403
    owner = login(app_db, "owner_a")
    assert owner.post(f"{W}/auth/users", json={"username": "newguy", "display_name": "N", "password": "0123456789x"}).status_code == 201


def test_password_hash_not_plain():
    h = workshop_auth.hash_password("secret-pass-1")
    assert "secret" not in h and workshop_auth.verify_password("secret-pass-1", h) and not workshop_auth.verify_password("x", h)


# ---------------------------------------------------------------- stock
def test_purchase_use_adjust(client):
    m = make_material(client)
    url = f"{W}/materials/{m['id']}/moves"
    assert client.post(url, json={"move_type": "purchase", "quantity": 5, "unit_cost": 2600}).json()["item"]["current_stock"] == 15
    r = client.post(url, json={"move_type": "use", "quantity": 12})
    assert r.json()["item"]["current_stock"] == 3 and r.json()["item"]["is_low"] is True
    assert client.post(url, json={"move_type": "adjust", "quantity": 2.5}).json()["item"]["current_stock"] == 2.5
    moves = client.get(url).json()["moves"]
    assert [mv["move_type"] for mv in moves] == ["adjust", "use", "purchase", "opening"]


def test_cannot_use_more_than_stock(client):
    m = make_material(client, opening_stock=2)
    r = client.post(f"{W}/materials/{m['id']}/moves", json={"move_type": "use", "quantity": 3})
    assert r.status_code == 422 and "not enough stock" in r.json()["detail"]


def test_invalid_category_rejected(client):
    assert client.post(f"{W}/materials", json={"name": "x", "category": "gold"}).status_code == 422


# ---------------------------------------------------------------- money in
def test_order_payments_and_dues(client):
    o = make_order(client, total=54000.50)
    url = f"{W}/orders/{o['id']}/payments"
    assert client.post(url, json={"amount": 20000, "method": "upi"}).json()["item"]["balance_due"] == 34000.5
    assert client.post(url, json={"amount": 40000}).status_code == 422
    assert client.post(url, json={"amount": 34000.5}).json()["item"]["balance_due"] == 0
    assert client.get(f"{W}/orders?only_due=true").json()["count"] == 0


def test_total_cannot_drop_below_paid(client):
    o = make_order(client, total=1000)
    client.post(f"{W}/orders/{o['id']}/payments", json={"amount": 600})
    assert client.patch(f"{W}/orders/{o['id']}", json={"total_amount": 500}).status_code == 422


def test_quote_not_counted_as_due(client):
    make_order(client, total=9000, status="quote")
    make_order(client, total=3000, customer="B")
    s = client.get(f"{W}/summary").json()
    assert s["total_due"] == 3000 and s["orders_with_dues"] == 1


# ---------------------------------------------------------------- money out (workers)
def test_upi_payout_needs_utr_and_blocks_duplicates(client):
    w = make_worker(client)
    base = {"worker_id": w, "amount": 800, "method": "upi"}
    assert client.post(f"{W}/payouts", json=base).status_code == 422  # no UTR
    assert client.post(f"{W}/payouts", json={**base, "utr": "12345"}).status_code == 422  # not 12 digits
    assert client.post(f"{W}/payouts", json={**base, "utr": "412345678901"}).status_code == 201
    assert client.post(f"{W}/payouts", json={**base, "utr": "412345678901"}).status_code == 409  # same UTR twice


def test_duplicate_bill_blocked_and_no_proof_flag(client):
    w = make_worker(client)
    bill = {"worker_id": w, "amount": 1500, "method": "cash", "purpose": "material", "bill_no": "a-101", "bill_shop": "Gupta Hardware"}
    assert client.post(f"{W}/payouts", json=bill).status_code == 201
    assert client.post(f"{W}/payouts", json={**bill, "bill_no": "A-101", "bill_shop": "gupta hardware"}).status_code == 409
    r = client.post(f"{W}/payouts", json={"worker_id": w, "amount": 500, "method": "cash", "purpose": "advance"})
    assert r.json()["item"]["has_proof"] is False
    rep = client.get(f"{W}/reports/weekly").json()
    assert len(rep["payouts_without_proof"]) == 1
    assert any(a["type"] == "no_proof" for a in rep["actions"])


def test_inactive_worker_cannot_be_paid(client):
    w = make_worker(client)
    client.patch(f"{W}/workers/{w}", json={"active": False})
    assert client.post(f"{W}/payouts", json={"worker_id": w, "amount": 10, "method": "cash"}).status_code == 422


# ---------------------------------------------------------------- home + weekly report
def test_summary_six_numbers(client):
    make_material(client, opening_stock=1, min_stock=5)
    due = (ist_today() + timedelta(days=3)).isoformat()
    o = make_order(client, total=10000, due_date=due)
    client.post(f"{W}/orders/{o['id']}/payments", json={"amount": 4000})
    w = make_worker(client)
    client.post(f"{W}/payouts", json={"worker_id": w, "amount": 1000, "method": "upi", "utr": "100000000001"})
    s = client.get(f"{W}/summary").json()
    assert s["total_due"] == 6000
    assert s["received_7d"] == 4000
    assert s["paid_out_7d"] == 1000
    assert s["net_7d"] == 3000
    assert s["low_stock_count"] == 1
    assert s["deliveries_due_7d"] == 1 and s["deliveries_overdue"] == 0


def test_weekly_report_numbers_are_exact(client):
    today = ist_today()
    old = (today - timedelta(days=10)).isoformat()
    m = make_material(client, opening_stock=10, cost_per_unit=100)
    client.post(f"{W}/materials/{m['id']}/moves", json={"move_type": "purchase", "quantity": 5, "unit_cost": 120})
    client.post(f"{W}/materials/{m['id']}/moves", json={"move_type": "use", "quantity": 3})
    o = make_order(client, total=50000, due_date=(today - timedelta(days=1)).isoformat())
    client.post(f"{W}/orders/{o['id']}/payments", json={"amount": 10000, "method": "upi"})
    client.post(f"{W}/orders/{o['id']}/payments", json={"amount": 5000, "method": "cash", "paid_on": old})  # outside week
    w = make_worker(client)
    client.post(f"{W}/payouts", json={"worker_id": w, "amount": 2400, "method": "upi", "utr": "200000000002", "purpose": "wage"})
    client.post(f"{W}/payouts", json={"worker_id": w, "amount": 700, "method": "cash", "purpose": "wage", "paid_on": old})  # outside week
    r = client.get(f"{W}/reports/weekly").json()
    assert r["money_in"]["total"] == 10000 and r["money_in"]["by_method"] == {"upi": 10000}
    assert r["money_out"]["total"] == 2400
    assert r["net_cash"] == 7600
    assert r["new_orders"] == {"count": 1, "value": 50000}
    assert r["dues"]["total"] == 35000
    assert r["deliveries"]["overdue"] == 1
    assert r["stock"]["bought_value"] == 600  # 5 x 120
    assert r["stock"]["used_value"] == 360  # 3 x 120 (cost after purchase)
    assert r["actions"][0] == {"type": "collect", "customer": "Sharma Interiors", "order": "12 dining chairs", "amount": 35000}


# ---------------------------------------------------------------- corrections (cancel, never delete)
def test_owner_can_cancel_payment_and_totals_update(app_db):
    owner = login(app_db, "owner_a")
    o = make_order(owner, total=10000)
    p = owner.post(f"{W}/orders/{o['id']}/payments", json={"amount": 4000}).json()
    pay_id = owner.get(f"{W}/payments").json()["items"][0]["id"]
    staff = login(app_db, "staff_a")
    assert staff.post(f"{W}/payments/{pay_id}/void", json={"reason": "typed wrong amount"}).status_code == 403
    assert owner.post(f"{W}/payments/{pay_id}/void", json={"reason": "typed wrong amount"}).status_code == 200
    assert owner.post(f"{W}/payments/{pay_id}/void", json={"reason": "again"}).status_code == 409
    assert owner.get(f"{W}/orders/{o['id']}").json()["item"]["balance_due"] == 10000
    item = owner.get(f"{W}/payments").json()["items"][0]
    assert item["voided"] is True and item["void_reason"] == "typed wrong amount"
    assert owner.get(f"{W}/summary").json()["received_7d"] == 0
    assert owner.get(f"{W}/reports/weekly").json()["voided_count"] == 1
    assert p["status"] == "ok"


def test_cancelled_utr_can_be_entered_again_correctly(client):
    w = make_worker(client)
    r = client.post(f"{W}/payouts", json={"worker_id": w, "amount": 8000, "method": "upi", "utr": "300000000003"})
    client.post(f"{W}/payouts/{r.json()['item']['id']}/void", json={"reason": "amount should be 800"})
    assert client.post(f"{W}/payouts", json={"worker_id": w, "amount": 800, "method": "upi", "utr": "300000000003"}).status_code == 201
    assert client.get(f"{W}/summary").json()["paid_out_7d"] == 800


# ---------------------------------------------------------------- advances
def test_advance_given_then_taken_back_from_wages(client):
    w = make_worker(client)
    client.post(f"{W}/payouts", json={"worker_id": w, "amount": 2000, "method": "cash", "purpose": "advance"})
    assert client.get(f"{W}/workers").json()["items"][0]["advance_pending"] == 2000
    base = {"worker_id": w, "amount": 3000, "method": "upi", "purpose": "wage"}
    assert client.post(f"{W}/payouts", json={**base, "utr": "400000000004", "deduct_advance": 2500}).status_code == 422  # more than pending
    assert client.post(f"{W}/payouts", json={**base, "utr": "400000000004", "purpose": "travel", "deduct_advance": 100}).status_code == 422
    assert client.post(f"{W}/payouts", json={**base, "utr": "400000000004", "deduct_advance": 1500}).status_code == 201
    assert client.get(f"{W}/workers").json()["items"][0]["advance_pending"] == 500
    rep = client.get(f"{W}/reports/weekly").json()
    assert rep["advances"]["total"] == 500 and rep["advances"]["workers"][0]["name"] == "Ramesh"


# ---------------------------------------------------------------- price jump + pay the shop directly
def test_price_jump_warning_and_report(client):
    m = make_material(client, cost_per_unit=100)
    url = f"{W}/materials/{m['id']}/moves"
    r = client.post(url, json={"move_type": "purchase", "quantity": 1, "unit_cost": 110}).json()
    assert r["price_change_pct"] == 10.0 and r["price_warning"] is False
    r = client.post(url, json={"move_type": "purchase", "quantity": 1, "unit_cost": 132}).json()
    assert r["price_change_pct"] == 20.0 and r["price_warning"] is True
    rep = client.get(f"{W}/reports/weekly").json()
    assert rep["price_jumps"][0]["change_pct"] == 20.0
    assert any(a["type"] == "price_jump" for a in rep["actions"])


def test_pay_shop_directly_on_stock_in(client):
    m = make_material(client, cost_per_unit=100, supplier="Gupta Hardware")
    url = f"{W}/materials/{m['id']}/moves"
    body = {"move_type": "purchase", "quantity": 10, "unit_cost": 100,
            "shop_payment": {"amount": 1000, "method": "upi", "shop": "Gupta Hardware"}}
    assert client.post(url, json=body).status_code == 422  # UPI needs UTR
    body["shop_payment"]["utr"] = "500000000005"
    assert client.post(url, json=body).status_code == 201
    assert client.post(url, json=body).status_code == 409  # same UTR again
    bad = {"move_type": "use", "quantity": 1, "shop_payment": {"amount": 1, "method": "cash", "shop": "x"}}
    assert client.post(url, json=bad).status_code == 422
    p = client.get(f"{W}/payouts").json()["items"][0]
    assert p["is_shop"] is True and p["worker_name"] == "Gupta Hardware" and p["purpose"] == "material" and p["has_proof"]
    assert client.get(f"{W}/summary").json()["paid_out_7d"] == 1000


# ---------------------------------------------------------------- passwords and staff
def test_change_password_logs_out_other_devices(app_db):
    phone, tablet = login(app_db), login(app_db)
    r = phone.post(f"{W}/auth/password", json={"current_password": "wrong", "new_password": "a-new-pass-123"})
    assert r.status_code == 403
    assert phone.post(f"{W}/auth/password", json={"current_password": "correct-horse-1", "new_password": "a-new-pass-123"}).status_code == 200
    assert phone.get(f"{W}/auth/me").status_code == 200
    assert tablet.get(f"{W}/auth/me").status_code == 401
    c = TestClient(app_db)
    assert c.post(f"{W}/auth/login", json={"username": "owner_a", "password": "a-new-pass-123"}).status_code == 200


def test_owner_switches_off_staff(app_db):
    staff = login(app_db, "staff_a")
    owner = login(app_db, "owner_a")
    users = owner.get(f"{W}/auth/users").json()["items"]
    assert {u["username"] for u in users} == {"owner_a", "staff_a"}  # never shows other businesses
    sid = next(u["id"] for u in users if u["username"] == "staff_a")
    me = next(u["id"] for u in users if u["is_me"])
    assert owner.patch(f"{W}/auth/users/{me}", json={"active": False}).status_code == 422
    assert owner.patch(f"{W}/auth/users/{sid}", json={"active": False}).status_code == 200
    assert staff.get(f"{W}/auth/me").status_code == 401
    assert staff.get(f"{W}/auth/users").status_code == 401


# ---------------------------------------------------------------- export
def test_accountant_export_csv(app_db):
    owner = login(app_db)
    o = make_order(owner, total=5000, customer="=HYPERLINK(evil)")
    owner.post(f"{W}/orders/{o['id']}/payments", json={"amount": 1500, "method": "upi"})
    w = make_worker(owner)
    owner.post(f"{W}/payouts", json={"worker_id": w, "amount": 800, "method": "upi", "utr": "600000000006"})
    month = ist_today().isoformat()[:7]
    r = owner.get(f"{W}/export.csv", params={"month": month})
    assert r.status_code == 200 and "text/csv" in r.headers["content-type"]
    text = r.content.decode("utf-8-sig")
    assert "Money in (customer)" in text and "1500.00" in text and "-800.00" in text and "UTR 600000000006" in text
    assert "'=HYPERLINK(evil)" in text  # formula made harmless
    assert login(app_db, "staff_a").get(f"{W}/export.csv", params={"month": month}).status_code == 403
    assert owner.get(f"{W}/export.csv", params={"month": "2026-13"}).status_code == 422


def test_upgrade_from_old_payouts_table_keeps_rows(tmp_path):
    conn = sqlite3.connect(tmp_path / "old.db")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE fw_payouts (id INTEGER PRIMARY KEY AUTOINCREMENT, business_id TEXT NOT NULL,
            worker_id INTEGER NOT NULL, amount_paise INTEGER NOT NULL, purpose TEXT NOT NULL DEFAULT 'wage',
            method TEXT NOT NULL DEFAULT 'upi', utr TEXT, bill_no TEXT, bill_shop TEXT, order_id INTEGER,
            paid_on TEXT NOT NULL, note TEXT, created_by INTEGER, created_at TEXT NOT NULL);
        CREATE UNIQUE INDEX uq_fw_payouts_utr ON fw_payouts(business_id, utr) WHERE utr IS NOT NULL;
        INSERT INTO fw_payouts (business_id, worker_id, amount_paise, paid_on, created_at, utr) VALUES ('a', 1, 5000, '2026-12-01', 'x', '123456789012');
    """)
    ensure_workshop_schema(conn)
    ensure_workshop_schema(conn)  # running twice is safe
    info = {r[1]: r for r in conn.execute("PRAGMA table_info(fw_payouts)")}
    assert info["worker_id"][3] == 0 and "voided_at" in info and "advance_deducted_paise" in info
    row = conn.execute("SELECT * FROM fw_payouts").fetchone()
    assert row["amount_paise"] == 5000 and row["utr"] == "123456789012"


def test_session_check_never_errors(app_db):
    c = TestClient(app_db)
    assert c.get(f"{W}/auth/session").json() == {"status": "ok", "user": None}
    c.post(f"{W}/auth/login", json={"username": "owner_a", "password": "correct-horse-1"})
    assert c.get(f"{W}/auth/session").json()["user"]["role"] == "owner"
