"""Security tests (DAST-style) against the real slim server app: authentication, sessions, authorization,
injection, input validation, headers, CSRF, path traversal, rate limiting. An attacker's view of every endpoint."""
import sqlite3
import statistics
import time
from datetime import timedelta

import pytest
from fastapi.testclient import TestClient

from conftest import PASSWORD, W, login_client
from routes import workshop_auth
from routes.workshop_routes import ist_today

PUBLIC = {"/api/v1/workshop/auth/login", "/api/v1/workshop/auth/logout", "/api/v1/workshop/auth/session",
          "/api/v1/workshop/auth/setup", "/healthz", "/", "/workshop.html"}
SQLI = ["' OR '1'='1", "'; DROP TABLE fw_payments; --", "1; DELETE FROM fw_users", "\" OR \"\"=\"",
        "' UNION SELECT password_hash FROM fw_users --", "admin'--", "1' AND SLEEP(5)--", "%27%20OR%201=1",
        "'||(SELECT username FROM fw_users)||'", "\\'; ATTACH DATABASE '/tmp/x.db' AS x; --"]
XSS = ["<script>alert(1)</script>", "<img src=x onerror=alert(1)>", "javascript:alert(1)", "\"><svg onload=alert(1)>"]


def all_routes(app):
    """(path, methods) for every route, including ones inside included routers (works across FastAPI versions)."""
    for r in app.routes:
        if hasattr(r, "effective_route_contexts"):
            for ctx in r.effective_route_contexts():
                yield ctx.path, set(ctx.methods or ())
        elif getattr(r, "path", None):
            yield r.path, set(getattr(r, "methods", None) or ())


def db(server):
    conn = sqlite3.connect(server.db_path)
    conn.row_factory = sqlite3.Row
    return conn


def make_material(c, **kw):
    body = {"name": "Teak", "category": "wood", "unit": "cft", "opening_stock": 10, "min_stock": 2, "cost_per_unit": 2500}
    body.update(kw)
    r = c.post(f"{W}/materials", json=body)
    assert r.status_code == 201, r.text
    return r.json()["item"]


def make_order(c, total=10000, **kw):
    cust = c.post(f"{W}/customers", json={"name": "Mehta"}).json()["item"]
    r = c.post(f"{W}/orders", json={"customer_id": cust["id"], "title": "Chairs", "total_amount": total, **kw})
    assert r.status_code == 201, r.text
    return r.json()["item"]


def make_worker(c):
    return c.post(f"{W}/workers", json={"name": "Ramesh", "trade": "carpenter", "rate": 800}).json()["id"]


# ================================================================ authentication & sessions
def test_every_private_endpoint_requires_login(server, anon):
    """Every API route (found automatically from the app) refuses anonymous callers with 401."""
    checked = 0
    for path, methods in all_routes(server.app):
        if not path.startswith("/api/") or path in PUBLIC:
            continue
        url = path.replace("{material_id}", "1").replace("{order_id}", "1").replace("{payment_id}", "1") \
                  .replace("{payout_id}", "1").replace("{worker_id}", "1").replace("{user_id}", "1")
        for method in methods - {"HEAD", "OPTIONS"}:
            r = anon.request(method, url, json={}, params={"month": "2026-01"})
            assert r.status_code == 401, (method, url, r.status_code)
            checked += 1
    assert checked >= 25


def test_forged_and_malformed_session_tokens_rejected(server):
    """Random, empty, very long and SQL-shaped session cookies/headers all get 401."""
    for token in ["x", "A" * 43, "A" * 5000, "' OR 1=1 --", "%00", ""]:
        c = TestClient(server.app, raise_server_exceptions=False, cookies={"fw_session": token})
        assert c.get(f"{W}/summary").status_code == 401
        c2 = TestClient(server.app, raise_server_exceptions=False, headers={"Authorization": f"Bearer {token}"})
        assert c2.get(f"{W}/summary").status_code == 401


def test_expired_session_rejected(server, owner):
    """A session past its expiry time stops working."""
    conn = db(server)
    conn.execute("UPDATE fw_sessions SET expires_at = '2000-01-01T00:00:00+00:00'")
    conn.commit()
    assert owner.get(f"{W}/summary").status_code == 401


def test_tokens_and_passwords_never_stored_plain(server):
    """The database holds no raw session token and no plain password (only salted PBKDF2 hashes)."""
    c = TestClient(server.app, raise_server_exceptions=False)
    token = c.post(f"{W}/auth/login", json={"username": "owner_a", "password": PASSWORD}).json()["token"]
    dump = "\n".join(db(server).iterdump())
    assert token not in dump and PASSWORD not in dump
    assert "pbkdf2_sha256$" in dump


def test_login_sets_fresh_token_no_session_fixation(server):
    """A cookie planted before login is replaced by a brand-new random token (no session fixation)."""
    c = TestClient(server.app, raise_server_exceptions=False, cookies={"fw_session": "attacker-chosen-value"})
    r = c.post(f"{W}/auth/login", json={"username": "owner_a", "password": PASSWORD})
    assert "attacker-chosen-value" not in r.headers["set-cookie"]
    assert len(r.json()["token"]) >= 40


def test_switched_off_user_loses_access_immediately(server, owner, staff):
    """When the owner switches a staff login off, its open session dies and it can't log in again."""
    sid = next(u["id"] for u in owner.get(f"{W}/auth/users").json()["items"] if u["username"] == "staff_a")
    owner.patch(f"{W}/auth/users/{sid}", json={"active": False})
    assert staff.get(f"{W}/summary").status_code == 401
    r = TestClient(server.app, raise_server_exceptions=False).post(f"{W}/auth/login", json={"username": "staff_a", "password": PASSWORD})
    assert r.status_code == 401


def test_same_answer_for_unknown_user_and_wrong_password(anon):
    """Unknown username and wrong password give the identical status and message (no username guessing)."""
    a = anon.post(f"{W}/auth/login", json={"username": "nobody_here", "password": "Wrong-Pass-1"})
    b = anon.post(f"{W}/auth/login", json={"username": "owner_a", "password": "Wrong-Pass-1"})
    assert (a.status_code, a.json()) == (b.status_code, b.json())


def test_login_timing_does_not_reveal_usernames(server, monkeypatch):
    """Login takes the same time for unknown users and real users with a wrong password (timing attack)."""
    monkeypatch.setattr(workshop_auth, "PBKDF2_ROUNDS", 200_000)
    if hasattr(workshop_auth, "_DUMMY_HASH"):
        monkeypatch.setattr(workshop_auth, "_DUMMY_HASH", workshop_auth.hash_password("dummy"))
    conn = db(server)
    conn.execute("UPDATE fw_users SET password_hash = ? WHERE username = 'owner_b'", (workshop_auth.hash_password(PASSWORD),))
    conn.commit()

    monkeypatch.setitem(server.RATE_LIMITS, "login", (1000, 60))
    c = TestClient(server.app, raise_server_exceptions=False)

    def timed(username):
        t = time.perf_counter()
        c.post(f"{W}/auth/login", json={"username": username, "password": "Wrong-Pass-1"})
        return time.perf_counter() - t

    timed("warm_up_x")
    unknown = statistics.median(timed(f"ghost_{i}") for i in range(6))
    known = statistics.median(timed("owner_b") for _ in range(4))  # stays under the 5-try lockout
    assert 0.6 < unknown / known < 1.6, (unknown, known)


def test_lockout_after_five_wrong_passwords(anon):
    """Five wrong passwords lock that account (from that attacker) for 15 minutes."""
    for _ in range(5):
        assert anon.post(f"{W}/auth/login", json={"username": "owner_a", "password": "nope-nope-1"}).status_code == 401
    assert anon.post(f"{W}/auth/login", json={"username": "owner_a", "password": PASSWORD}).status_code == 429


def test_attacker_cannot_lock_owner_out_from_another_ip(server, monkeypatch):
    """An attacker's wrong passwords from their IP must not lock the real owner out on his own phone (lockout DoS)."""
    monkeypatch.setattr(server, "TRUST_PROXY", True)
    attacker = TestClient(server.app, raise_server_exceptions=False, headers={"X-Forwarded-For": "203.0.113.66"})
    for _ in range(6):
        attacker.post(f"{W}/auth/login", json={"username": "owner_a", "password": "guess-guess-1"})
    owner_phone = TestClient(server.app, raise_server_exceptions=False, headers={"X-Forwarded-For": "198.51.100.7"})
    assert owner_phone.post(f"{W}/auth/login", json={"username": "owner_a", "password": PASSWORD}).status_code == 200


def test_distributed_guessing_still_locks_account(server, monkeypatch):
    """Guessing from many IPs (botnet) still locks the account after enough total failures."""
    monkeypatch.setattr(server, "TRUST_PROXY", True)
    codes = []
    for i in range(60):
        c = TestClient(server.app, raise_server_exceptions=False, headers={"X-Forwarded-For": f"10.0.{i // 250}.{i % 250}"})
        codes.append(c.post(f"{W}/auth/login", json={"username": "owner_a", "password": f"guess-{i}-xx"}).status_code)
    assert 429 in codes


def test_setup_disabled_without_code_and_unicode_safe(server, monkeypatch, anon):
    """Owner setup is off without WORKSHOP_SETUP_CODE; with it, wrong or non-English codes are refused cleanly (no crash)."""
    body = {"setup_code": "x", "business_id": "new-shop", "username": "newowner", "display_name": "N", "password": "Very-Long-Pass-77"}
    monkeypatch.delenv("WORKSHOP_SETUP_CODE", raising=False)
    assert anon.post(f"{W}/auth/setup", json=body).status_code == 403
    monkeypatch.setenv("WORKSHOP_SETUP_CODE", "correct-code-123")
    for code in ["wrong", "कोड-हिंदी", "ñ" * 50, "\u0000"]:
        assert anon.post(f"{W}/auth/setup", json={**body, "setup_code": code}).status_code == 403
    assert anon.post(f"{W}/auth/setup", json={**body, "business_id": "shop-a", "setup_code": "correct-code-123"}).status_code == 409


def test_common_and_username_passwords_refused(owner):
    """Very common passwords and password = username are refused when creating logins or changing passwords."""
    for pw in ["1234567890", "password123", "qwertyuiop", "abcdefghij", "newperson1"]:
        r = owner.post(f"{W}/auth/users", json={"username": "newperson1", "display_name": "N", "password": pw})
        assert r.status_code == 422, pw
    r = owner.post(f"{W}/auth/password", json={"current_password": PASSWORD, "new_password": "1234567890"})
    assert r.status_code == 422


def test_password_change_cannot_be_brute_forced(owner):
    """With a stolen session, guessing the current password in 'change password' is stopped after 5 tries."""
    codes = [owner.post(f"{W}/auth/password", json={"current_password": f"guess-{i}-pass", "new_password": "Brand-New-Pass-55"}).status_code for i in range(7)]
    assert codes[:5] == [403] * 5 and codes[5] == 429 and codes[6] == 429


# ================================================================ authorization
def test_other_business_cannot_touch_my_data(server, owner, other_owner):
    """Business B gets 'not found' for every one of business A's records (read and write), and A's data is unchanged."""
    m = make_material(owner)
    o = make_order(owner)
    owner.post(f"{W}/orders/{o['id']}/payments", json={"amount": 100})
    pay_id = owner.get(f"{W}/payments").json()["items"][0]["id"]
    w = make_worker(owner)
    po = owner.post(f"{W}/payouts", json={"worker_id": w, "amount": 50, "method": "cash"}).json()["item"]["id"]
    staff_id = next(u["id"] for u in owner.get(f"{W}/auth/users").json()["items"] if u["username"] == "staff_a")
    attacks = [
        ("GET", f"/materials/{m['id']}/moves", None), ("PATCH", f"/materials/{m['id']}", {"name": "hacked"}),
        ("POST", f"/materials/{m['id']}/moves", {"move_type": "use", "quantity": 1}),
        ("GET", f"/orders/{o['id']}", None), ("PATCH", f"/orders/{o['id']}", {"title": "hacked"}),
        ("POST", f"/orders/{o['id']}/payments", {"amount": 1}), ("POST", f"/payments/{pay_id}/void", {"reason": "hacked"}),
        ("PATCH", f"/workers/{w}", {"name": "hacked"}), ("POST", "/payouts", {"worker_id": w, "amount": 1, "method": "cash"}),
        ("POST", f"/payouts/{po}/void", {"reason": "hacked"}), ("PATCH", f"/auth/users/{staff_id}", {"active": False}),
    ]
    for method, path, body in attacks:
        r = other_owner.request(method, W + path, json=body)
        assert r.status_code == 404, (method, path, r.status_code)
    assert other_owner.get(f"{W}/materials").json()["count"] == 0
    assert other_owner.get(f"{W}/payouts").json()["count"] == 0
    assert other_owner.get(f"{W}/workers").json()["count"] == 0
    assert owner.get(f"{W}/orders/{o['id']}").json()["item"]["title"] == "Chairs"
    assert owner.get(f"{W}/materials").json()["items"][0]["name"] == "Teak"


def test_staff_blocked_from_owner_actions(staff):
    """Staff get 403 for: cancel entries, accountant export, list/add/switch-off logins."""
    month = ist_today().isoformat()[:7]
    for method, path, body in [("POST", "/payments/1/void", {"reason": "xyz"}), ("POST", "/payouts/1/void", {"reason": "xyz"}),
                               ("GET", f"/export.csv?month={month}", None), ("GET", "/auth/users", None),
                               ("POST", "/auth/users", {"username": "evil", "display_name": "E", "password": "Very-Long-Pass-77"}),
                               ("PATCH", "/auth/users/1", {"active": False})]:
        assert staff.request(method, W + path, json=body).status_code == 403, path


def test_staff_cannot_lower_what_a_customer_owes(owner, staff):
    """Staff can't change an order's total or cancel it (a classic way to pocket a customer's cash); owner can."""
    o = make_order(owner, total=50000)
    assert staff.patch(f"{W}/orders/{o['id']}", json={"total_amount": 30000}).status_code == 403
    assert staff.patch(f"{W}/orders/{o['id']}", json={"status": "cancelled"}).status_code == 403
    assert owner.get(f"{W}/orders/{o['id']}").json()["item"]["total_amount"] == 50000
    assert owner.patch(f"{W}/orders/{o['id']}", json={"total_amount": 45000}).status_code == 200


def test_no_role_escalation(owner, staff):
    """Nobody can create an 'admin' role or make themselves owner through extra fields."""
    assert owner.post(f"{W}/auth/users", json={"username": "x_admin", "display_name": "X", "password": "Very-Long-Pass-77", "role": "admin"}).status_code == 422
    staff.patch(f"{W}/auth/users/2", json={"active": True, "role": "owner"})
    assert staff.get(f"{W}/auth/me").json()["user"]["role"] == "staff"


def test_mass_assignment_ignored(server, owner):
    """Extra fields (business_id, id, current_stock, created_by, voided_at) in requests are ignored."""
    m = owner.post(f"{W}/materials", json={"name": "Ply", "business_id": "shop-b", "id": 999, "current_stock": 5000}).json()["item"]
    assert m["business_id"] == "shop-a" and m["id"] != 999 and m["current_stock"] == 0
    owner.patch(f"{W}/materials/{m['id']}", json={"current_stock": 9999, "business_id": "shop-b"})
    assert owner.get(f"{W}/materials").json()["items"][0]["current_stock"] == 0
    w = make_worker(owner)
    p = owner.post(f"{W}/payouts", json={"worker_id": w, "amount": 10, "method": "cash", "created_by": 99, "voided_at": "2026-01-01", "business_id": "shop-b"}).json()["item"]
    assert p["voided"] is False
    row = db(server).execute("SELECT business_id, created_by FROM fw_payouts").fetchone()
    assert row["business_id"] == "shop-a" and row["created_by"] != 99


# ================================================================ injection
def test_sql_injection_in_every_text_field(server, owner):
    """SQL injection payloads in every text field are stored as plain text; no table is dropped, nothing crashes."""
    tables_before = {r[0] for r in db(server).execute("SELECT name FROM sqlite_master")}
    w = make_worker(owner)
    for p in SQLI:
        assert owner.post(f"{W}/materials", json={"name": p, "supplier": p, "notes": p}).status_code == 201
        c = owner.post(f"{W}/customers", json={"name": p, "city": p, "notes": p})
        assert c.status_code == 201
        assert owner.post(f"{W}/orders", json={"customer_id": c.json()["item"]["id"], "title": p, "total_amount": 5, "notes": p}).status_code == 201
        assert owner.post(f"{W}/workers", json={"name": p}).status_code == 201
        r = owner.post(f"{W}/payouts", json={"worker_id": w, "amount": 1, "method": "cash", "bill_no": p[:40], "bill_shop": p, "note": p})
        assert r.status_code in (201, 409), r.text
        assert owner.post(f"{W}/auth/login", json={"username": p[:40] if len(p) >= 3 else p + "xx", "password": p}).status_code in (401, 422, 429)  # 429 = login rate limit kicked in (safe)
    tables_after = {r[0] for r in db(server).execute("SELECT name FROM sqlite_master")}
    assert tables_before == tables_after
    names = {m["name"] for m in owner.get(f"{W}/materials").json()["items"]}
    assert set(SQLI) <= names
    assert db(server).execute("SELECT COUNT(*) FROM fw_users").fetchone()[0] == 3


def test_sql_injection_in_query_and_path_params(owner):
    """Injection in query strings and URL paths gives 404/422, never a crash or extra data."""
    for p in SQLI:
        for path, params in [("/materials", {"include_archived": p}), ("/orders", {"only_due": p}), ("/payouts", {"worker_id": p}),
                             ("/payments", {"limit": p}), ("/reports/weekly", {"end": p}), ("/export.csv", {"month": p})]:
            assert owner.get(W + path, params=params).status_code == 422, (path, p)
        assert owner.get(f"{W}/orders/{p}").status_code in (404, 422)
        assert owner.post(f"{W}/materials/{p}/moves", json={"move_type": "use", "quantity": 1}).status_code in (404, 422)


def test_stored_xss_returned_as_data_not_html(server, owner):
    """Script tags in names are returned as JSON text (never HTML), and pages carry a strict CSP that blocks inline scripts."""
    for p in XSS:
        owner.post(f"{W}/customers", json={"name": p})
    r = owner.get(f"{W}/customers")
    assert r.headers["content-type"].startswith("application/json")
    assert {c["name"] for c in r.json()["items"]} == set(XSS)
    page = TestClient(server.app).get("/workshop.html")
    csp = page.headers["content-security-policy"]
    assert "script-src 'self'" in csp and "unsafe-inline" not in csp.split("script-src")[1].split(";")[0]


def test_frontend_has_no_raw_html_sinks():
    """Static check: workshop screens never use dangerouslySetInnerHTML, innerHTML, eval or new Function."""
    from pathlib import Path
    src = Path(__file__).resolve().parents[3] / "friday-insights" / "src" / "components" / "Workshop"
    text = "\n".join(p.read_text() for p in src.glob("*.js*"))
    for bad in ["dangerouslySetInnerHTML", "innerHTML", "eval(", "new Function", "document.write"]:
        assert bad not in text, bad


def test_csv_export_neutralises_formulas(owner):
    """Names starting with = + - @ tab or CR become plain text in the accountant CSV (spreadsheet formula injection)."""
    for i, p in enumerate(["=cmd|' /C calc'!A0", "+SUM(A1)", "-2+3", "@HYPERLINK(\"http://x\")", "\tTAB", "\rCR"]):
        o = make_order(owner, total=100)
        owner.post(f"{W}/customers", json={"name": p})
        cust = [c for c in owner.get(f"{W}/customers").json()["items"] if c["name"] == p.strip()] or [None]
        if cust[0]:
            oo = owner.post(f"{W}/orders", json={"customer_id": cust[0]["id"], "title": p, "total_amount": 100}).json()["item"]
            owner.post(f"{W}/orders/{oo['id']}/payments", json={"amount": 1})
    text = owner.get(f"{W}/export.csv", params={"month": ist_today().isoformat()[:7]}).content.decode("utf-8-sig")
    for line in text.splitlines()[1:]:
        for cell in line.split(","):
            cell = cell.strip('"')
            assert not cell[:1] in ("=", "+", "@", "\t", "\r"), line
            assert not (cell[:1] == "-" and not cell[1:2].isdigit()), line


# ================================================================ input validation
def test_control_characters_and_blank_names_refused(owner):
    """Names that are blank/whitespace or contain hidden control characters (null byte etc.) are refused."""
    for bad in ["   ", "\t\n", "abc\x00def", "evil\x1b[31m", "x‮exe.txt"]:
        assert owner.post(f"{W}/materials", json={"name": bad}).status_code == 422, repr(bad)
        assert owner.post(f"{W}/customers", json={"name": bad}).status_code == 422, repr(bad)


def test_hindi_and_emoji_names_allowed(owner):
    """Real Indian names work: Hindi, Punjabi, Urdu and emoji are stored and returned exactly."""
    for name in ["मेहता इंटीरियर्स", "ਸਿੰਘ ਫਰਨੀਚਰ", "خان صاحب", "Café 🪑 Store"]:
        assert owner.post(f"{W}/customers", json={"name": name}).status_code == 201
    names = {c["name"] for c in owner.get(f"{W}/customers").json()["items"]}
    assert "मेहता इंटीरियर्स" in names and "Café 🪑 Store" in names


def test_huge_numbers_refused_not_crash(owner):
    """Absurd amounts (₹10^17, 10^30) and quantities are refused with 422, never a server crash."""
    o = make_order(owner, total=1000)
    m = make_material(owner)
    w = make_worker(owner)
    for big in [1e17, 1e30, 10**25]:
        assert owner.post(f"{W}/orders/{o['id']}/payments", json={"amount": big}).status_code == 422
        assert owner.post(f"{W}/payouts", json={"worker_id": w, "amount": big, "method": "cash"}).status_code == 422
        assert owner.post(f"{W}/materials/{m['id']}/moves", json={"move_type": "purchase", "quantity": big}).status_code == 422
        cust = owner.post(f"{W}/customers", json={"name": "Big"}).json()["item"]
        assert owner.post(f"{W}/orders", json={"customer_id": cust["id"], "title": "x", "total_amount": big}).status_code == 422


def test_nan_and_infinity_refused(owner):
    """NaN / Infinity sent as numbers are refused."""
    o = make_order(owner)
    for raw in ['{"amount": NaN}', '{"amount": Infinity}', '{"amount": "NaN"}', '{"amount": "-Infinity"}']:
        r = owner.post(f"{W}/orders/{o['id']}/payments", content=raw, headers={"content-type": "application/json"})
        assert r.status_code == 422, raw


def test_fractions_of_a_paisa_refused(owner):
    """Amounts below one paisa or with more than 2 decimals (₹0.001) are refused, so no ₹0 payments get recorded."""
    o = make_order(owner)
    w = make_worker(owner)
    assert owner.post(f"{W}/orders/{o['id']}/payments", json={"amount": 0.001}).status_code == 422
    assert owner.post(f"{W}/orders/{o['id']}/payments", json={"amount": 10.555}).status_code == 422
    assert owner.post(f"{W}/payouts", json={"worker_id": w, "amount": 0.004, "method": "cash"}).status_code == 422
    assert owner.get(f"{W}/payments").json()["count"] == 0


def test_tiny_quantities_refused(owner):
    """Quantities with more than 3 decimals (0.0001) are refused instead of silently saved as 0."""
    m = make_material(owner)
    assert owner.post(f"{W}/materials/{m['id']}/moves", json={"move_type": "purchase", "quantity": 0.0001}).status_code == 422
    assert owner.post(f"{W}/materials/{m['id']}/moves", json={"move_type": "use", "quantity": 0.0004}).status_code == 422


def test_negative_and_zero_values_refused(owner):
    """Negative or zero amounts and quantities are refused everywhere."""
    o = make_order(owner)
    m = make_material(owner)
    w = make_worker(owner)
    for v in [-1, 0, -0.01]:
        assert owner.post(f"{W}/orders/{o['id']}/payments", json={"amount": v}).status_code == 422
        assert owner.post(f"{W}/payouts", json={"worker_id": w, "amount": v, "method": "cash"}).status_code == 422
        assert owner.post(f"{W}/materials/{m['id']}/moves", json={"move_type": "use", "quantity": v}).status_code == 422
    assert owner.post(f"{W}/materials", json={"name": "N", "opening_stock": -5}).status_code == 422


def test_future_and_ancient_dates_refused(owner):
    """Payments dated in the future (or before 2000) are refused, so nobody can pre-date money into next week's report."""
    o = make_order(owner)
    w = make_worker(owner)
    future = (ist_today() + timedelta(days=3)).isoformat()
    for d in [future, "2099-01-01", "1900-01-01"]:
        assert owner.post(f"{W}/orders/{o['id']}/payments", json={"amount": 10, "paid_on": d}).status_code == 422, d
        assert owner.post(f"{W}/payouts", json={"worker_id": w, "amount": 10, "method": "cash", "paid_on": d}).status_code == 422, d


def test_payment_on_quote_refused(owner):
    """Money can't be recorded against a quote (it must be confirmed first), so totals never disagree with dues."""
    q = make_order(owner, total=9000, status="quote")
    assert owner.post(f"{W}/orders/{q['id']}/payments", json={"amount": 1000}).status_code == 422


def test_overlong_and_wrong_type_inputs(owner):
    """Too-long text, wrong types and malformed JSON get 422, never 500."""
    assert owner.post(f"{W}/materials", json={"name": "x" * 5000}).status_code == 422
    assert owner.post(f"{W}/materials", json={"name": ["a"]}).status_code == 422
    assert owner.post(f"{W}/materials", json={"name": {"$ne": 1}}).status_code == 422
    assert owner.post(f"{W}/orders", json={"customer_id": "abc", "title": "t", "total_amount": 1}).status_code == 422
    r = owner.post(f"{W}/materials", content="{bad json", headers={"content-type": "application/json"})
    assert r.status_code == 422
    assert owner.get(f"{W}/payments", params={"limit": 10**9}).status_code == 422


def test_phone_and_upi_formats_checked(owner):
    """Phone numbers and UPI IDs must look real (digits/+ for phone, name@bank for UPI)."""
    assert owner.post(f"{W}/customers", json={"name": "A", "phone": "<script>"}).status_code == 422
    assert owner.post(f"{W}/customers", json={"name": "A", "phone": "+91 98140 12345"}).status_code == 201
    assert owner.post(f"{W}/workers", json={"name": "B", "upi_id": "not an upi"}).status_code == 422
    assert owner.post(f"{W}/workers", json={"name": "B", "upi_id": "ramesh.k@okhdfc"}).status_code == 201


# ================================================================ transport, headers, CSRF, static files
def test_security_headers_on_every_kind_of_response(server, anon, owner):
    """CSP, nosniff, frame-deny, no-referrer appear on page, API, 401, 404 and 422 responses."""
    responses = [anon.get("/workshop.html"), anon.get(f"{W}/summary"), anon.get("/nope"), owner.get(f"{W}/summary"),
                 owner.post(f"{W}/materials", json={})]
    for r in responses:
        assert "default-src 'self'" in r.headers.get("content-security-policy", ""), r.url
        assert r.headers.get("x-content-type-options") == "nosniff"
        assert r.headers.get("x-frame-options") == "DENY"
        assert r.headers.get("referrer-policy") == "no-referrer"


def test_internal_errors_leak_nothing(server, owner, monkeypatch):
    """If something crashes, the response is a plain 'Internal Server Error' with no code, paths or SQL."""
    from routes import workshop_routes
    monkeypatch.setattr(workshop_routes, "build_weekly_report", lambda *a, **k: 1 / 0)
    r = owner.get(f"{W}/reports/weekly")
    assert r.status_code == 500
    assert "Traceback" not in r.text and "ZeroDivision" not in r.text and ".py" not in r.text


def test_csrf_simple_requests_rejected(owner):
    """Cross-site forms can't post data: non-JSON bodies (text/plain, form) are refused; cookie is SameSite=Strict."""
    o = make_order(owner)
    r1 = owner.post(f"{W}/orders/{o['id']}/payments", content='{"amount": 5}', headers={"content-type": "text/plain"})
    r2 = owner.post(f"{W}/orders/{o['id']}/payments", data={"amount": "5"})
    assert r1.status_code == 422 and r2.status_code == 422
    assert owner.get(f"{W}/payments").json()["count"] == 0


def test_cookie_flags(server, monkeypatch):
    """Login cookie is HttpOnly, SameSite=Strict, scoped to the API path, and Secure behind HTTPS."""
    c = TestClient(server.app, raise_server_exceptions=False)
    ck = c.post(f"{W}/auth/login", json={"username": "owner_a", "password": PASSWORD}).headers["set-cookie"].lower()
    assert "httponly" in ck and "samesite=strict" in ck and "path=/api/v1/workshop" in ck
    monkeypatch.setenv("WORKSHOP_COOKIE_SECURE", "1")
    ck2 = c.post(f"{W}/auth/login", json={"username": "owner_a", "password": PASSWORD}).headers["set-cookie"].lower()
    assert "secure" in ck2


def test_no_cors_for_other_websites(anon, owner):
    """Other websites get no CORS permission, so their scripts can't read Workshop data."""
    r = owner.get(f"{W}/summary", headers={"Origin": "https://evil.example"})
    assert "access-control-allow-origin" not in {k.lower() for k in r.headers}
    pre = anon.options(f"{W}/summary", headers={"Origin": "https://evil.example", "Access-Control-Request-Method": "GET"})
    assert "access-control-allow-origin" not in {k.lower() for k in pre.headers}


@pytest.mark.parametrize("path", ["/workshop.db", "/data/workshop.db", "/.env", "/assets/../workshop.db",
                                  "/assets/%2e%2e/workshop.db", "/assets/..%2fworkshop.db", "/workshop/..%2f..%2fworkshop.db",
                                  "/assets/%2e%2e%2f%2e%2e%2fetc%2fpasswd", "/workshop/../../../../etc/passwd",
                                  "/assets/....//....//workshop.db", "/static/../workshop.db", "/backups/", "/.git/config"])
def test_path_traversal_cannot_reach_database(server, anon, path):
    """Path tricks can't download the database, .env, backups or system files."""
    r = anon.get(path)
    assert r.status_code in (404, 400, 405, 307, 308), (path, r.status_code)
    assert b"SQLite format" not in r.content and b"root:" not in r.content


def test_docs_and_schema_hidden(anon):
    """API docs and schema (/docs, /redoc, /openapi.json) are not published."""
    for p in ["/docs", "/redoc", "/openapi.json", "/api/v1/workshop/docs"]:
        assert anon.get(p).status_code == 404


def test_unusual_http_methods_refused(anon, owner):
    """TRACE/PUT/DELETE on API routes are refused (405/404), nothing is deleted."""
    for m in ["TRACE", "PUT", "DELETE"]:
        assert owner.request(m, f"{W}/materials").status_code in (404, 405)
    assert owner.request("DELETE", f"{W}/auth/users/1").status_code in (404, 405)


def test_oversized_request_body_refused(owner):
    """A 2 MB request body is refused with 413 by the app itself (not only by Caddy)."""
    r = owner.post(f"{W}/materials", content=b'{"name": "' + b"a" * 2_000_000 + b'"}', headers={"content-type": "application/json"})
    assert r.status_code == 413


def test_spoofed_forwarded_for_cannot_dodge_rate_limit(server, monkeypatch):
    """Faking X-Forwarded-For can't dodge the login rate limit: the address added by our own proxy (last hop) is used."""
    monkeypatch.setattr(server, "TRUST_PROXY", True)
    monkeypatch.setitem(server.RATE_LIMITS, "login", (5, 60))
    codes = []
    for i in range(8):
        c = TestClient(server.app, raise_server_exceptions=False, headers={"X-Forwarded-For": f"1.2.3.{i}, 203.0.113.9"})
        codes.append(c.post(f"{W}/auth/login", json={"username": f"x{i}abc", "password": "y"}).status_code)
    assert 429 in codes, codes


def test_health_check_reveals_nothing(anon):
    """/healthz says only 'ok': no version, paths or database details."""
    r = anon.get("/healthz")
    assert r.json() == {"status": "ok"} and "server" not in {k.lower() for k in r.headers if k.lower() == "server" and "uvicorn" in r.headers[k].lower()}
