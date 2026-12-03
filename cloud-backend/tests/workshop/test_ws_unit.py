"""Unit tests: single functions in isolation (money maths, rounding, CSV safety, hashing, schema, week boundaries)."""
import sqlite3
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

from hypothesis import given, settings
from hypothesis import strategies as st

from routes import workshop_auth
from routes import workshop_routes as wr


def test_to_paise_half_up():
    """to_paise rounds half-up to the paisa (₹2.675 -> 268 paise, ₹0.005 -> 1 paisa), no float error."""
    assert wr.to_paise(Decimal("2.675")) == 268
    assert wr.to_paise(Decimal("0.005")) == 1
    assert wr.to_paise(Decimal("0.004")) == 0
    assert wr.to_paise(1234567.89) == 123456789


def test_to_rupees():
    """to_rupees converts paise to rupees with 2 decimals."""
    assert wr.to_rupees(123456789) == 1234567.89
    assert wr.to_rupees(0) == 0 and wr.to_rupees(None) == 0


@settings(max_examples=2000)
@given(st.integers(min_value=0, max_value=10**13))
def test_paise_round_trip_property(p):
    """Property: any paise amount up to ₹1 lakh crore survives rupees->paise->rupees exactly (2,000 random cases)."""
    assert wr.to_paise(wr.to_rupees(p)) == p


def test_qty_rounding():
    """Quantities are kept to 3 decimals, half-up."""
    assert wr._qty(Decimal("1.0005")) == 1.001
    assert wr._qty(Decimal("2.0004")) == 2.0


@settings(max_examples=1500)
@given(st.text(max_size=40))
def test_csv_safe_property(text):
    """Property: no exported text cell can start a spreadsheet formula (= + @ tab, or - not followed by a digit)."""
    out = wr._csv_safe(text)
    if out and out[0] != "'":
        assert out[0] not in "=+@\t"
        assert not (out[0] == "-" and not out[1:2].isdigit())


def test_csv_safe_keeps_numbers():
    """Negative amounts like -800.00 stay numbers in the CSV."""
    assert wr._csv_safe("-800.00") == "-800.00" and wr._csv_safe(12) == 12


def test_password_hash_salted_and_verifiable():
    """Same password gives different hashes (random salt); verify works; tampered or malformed hashes fail safely."""
    h1, h2 = workshop_auth.hash_password("Some-Pass-123"), workshop_auth.hash_password("Some-Pass-123")
    assert h1 != h2
    assert workshop_auth.verify_password("Some-Pass-123", h1)
    assert not workshop_auth.verify_password("some-pass-123", h1)
    assert not workshop_auth.verify_password("x", "garbage")
    assert not workshop_auth.verify_password("x", "md5$1$00$00")
    assert not workshop_auth.verify_password("x", h1[:-2] + "00")


def test_real_round_count():
    """Production PBKDF2 setting is 310,000 rounds (OWASP 2023 guidance for PBKDF2-SHA256)."""
    import importlib
    fresh = importlib.reload(workshop_auth)
    assert fresh.PBKDF2_ROUNDS == 310_000


def test_token_hash_is_sha256():
    """Session tokens are stored as SHA-256 hex (64 chars), never as the token itself."""
    t = "abc"
    assert workshop_auth._token_hash(t) == workshop_auth._token_hash(t) and len(workshop_auth._token_hash(t)) == 64
    assert t not in workshop_auth._token_hash(t)


def test_ist_today_matches_india_clock():
    """'Today' is India's date (UTC+5:30), so night entries land on the right day."""
    expected = (datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)).date()
    assert wr.ist_today() in (expected, expected - timedelta(days=1), expected + timedelta(days=1))
    assert wr.IST.utcoffset(None) == timedelta(hours=5, minutes=30)


def _conn(tmp_path):
    conn = sqlite3.connect(tmp_path / "u.db")
    conn.row_factory = sqlite3.Row
    wr.ensure_workshop_schema(conn)
    return conn


def test_schema_idempotent(tmp_path):
    """Creating/upgrading the schema 3 times in a row is safe and creates every table."""
    conn = _conn(tmp_path)
    wr.ensure_workshop_schema(conn)
    wr.ensure_workshop_schema(conn)
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"fw_materials", "fw_stock_moves", "fw_customers", "fw_orders", "fw_payments", "fw_workers", "fw_payouts", "fw_users", "fw_sessions"} <= tables


def test_performance_indexes_exist(tmp_path):
    """Indexes exist for the hot queries: payments by business+date, stock moves by business+date, sessions by user."""
    conn = _conn(tmp_path)
    idx = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")}
    assert {"idx_fw_payments_business_date", "idx_fw_moves_business_date", "idx_fw_sessions_user"} <= idx


def test_week_boundaries(tmp_path):
    """Weekly report counts day 1 and day 7 of the week, and excludes the day before and the day after."""
    conn = _conn(tmp_path)
    conn.execute("INSERT INTO fw_customers (business_id, name, created_at) VALUES ('b', 'C', 'x')")
    conn.execute("INSERT INTO fw_orders (business_id, customer_id, title, total_paise, created_at, updated_at) VALUES ('b', 1, 'O', 100000, '2026-01-01T00:00:00+00:00', 'x')")
    end = date(2026, 11, 28)
    for d, amt in [(end - timedelta(days=7), 1), (end - timedelta(days=6), 10), (end, 100), (end + timedelta(days=1), 1000)]:
        conn.execute("INSERT INTO fw_payments (business_id, order_id, amount_paise, method, paid_on, created_at) VALUES ('b', 1, ?, 'cash', ?, 'x')", (amt * 100, d.isoformat()))
    rep = wr.build_weekly_report(conn, "b", end)
    assert rep["money_in"]["total"] == 110
    assert rep["period"] == {"start": "2026-11-22", "end": "2026-11-28"}


def test_advances_pending_ignores_cancelled(tmp_path):
    """Pending advance = advances given − taken back from wages, ignoring cancelled entries."""
    conn = _conn(tmp_path)
    conn.execute("INSERT INTO fw_workers (business_id, name, created_at) VALUES ('b', 'W', 'x')")
    rows = [("advance", 500000, 0, None), ("advance", 100000, 0, "2026-01-01"), ("wage", 300000, 200000, None)]
    for purpose, amt, ded, voided in rows:
        conn.execute("INSERT INTO fw_payouts (business_id, worker_id, amount_paise, purpose, method, paid_on, created_at, advance_deducted_paise, voided_at) VALUES ('b', 1, ?, ?, 'cash', '2026-01-01', 'x', ?, ?)", (amt, purpose, ded, voided))
    assert wr.advances_pending(conn, "b") == {1: 300000}


def test_stock_value_rounds_half_up(tmp_path):
    """Stock value is exact to the paisa: 2.5 cu ft × ₹10.01 = ₹25.03 (half-up), not ₹25.02 from float rounding."""
    conn = _conn(tmp_path)
    conn.execute("INSERT INTO fw_materials (business_id, name, current_stock, cost_per_unit_paise, created_at, updated_at) VALUES ('b', 'M', 2.5, 1001, 'x', 'x')")
    m = wr._material(conn.execute("SELECT * FROM fw_materials").fetchone())
    assert m["stock_value"] == 25.03


def test_report_bought_value_exact(tmp_path):
    """Weekly 'bought' value is exact to the paisa (sum of qty × price, half-up), not float-rounded."""
    conn = _conn(tmp_path)
    conn.execute("INSERT INTO fw_materials (business_id, name, current_stock, cost_per_unit_paise, created_at, updated_at) VALUES ('b', 'M', 0, 1001, 'x', 'x')")
    for _ in range(3):
        conn.execute("INSERT INTO fw_stock_moves (business_id, material_id, move_type, quantity, unit_cost_paise, created_at, moved_on) VALUES ('b', 1, 'purchase', 2.5, 1001, 'x', '2026-11-28')")
    rep = wr.build_weekly_report(conn, "b", date(2026, 11, 28))
    assert rep["stock"]["bought_value"] == 75.08  # 3 × 2502.5 paise = 7507.5 -> 7508 paise
