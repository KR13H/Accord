"""Accord Workshop: a simple ERP module for furniture makers.

Every endpoint needs a logged-in user (see workshop_auth.py). The business is taken from the
login, never from the request.

Phase 1 covers:
  * Materials stock (wood, fabric, foam, hardware, polish ...) with a full
    movement history (purchase / use / adjust) and low-stock alerts.
  * Customers and orders, so that payments and dues have something to belong to.
  * Payments received against orders, and dues (order total minus payments).
  * Workers (carpenters, electricians, tilers, majdoor...) and payouts to them, with UPI reference
    (UTR) logging, duplicate-UTR and duplicate-bill blocking, and "no proof" flags.
  * Home screen numbers (6) and an accurate weekly report.

Designed for later phases (tables/columns already in place, no UI yet):
  * Quotes: fw_orders.status starts at 'quote' and moves to 'confirmed'.
  * Production: fw_orders.stage and fw_stock_moves.order_id (material used on an order).

Money is stored as integer paise to avoid rounding errors; the API speaks rupees.
All tables are prefixed with fw_ so they never clash with older Accord tables.
"""
from __future__ import annotations

import csv
import io
import re
import sqlite3
import threading
import unicodedata
from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Annotated, Any, Callable, ClassVar, Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query
from fastapi.responses import Response
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator, model_validator

from routes.workshop_auth import AUTH_SCHEMA, CurrentUser, build_auth

DEFAULT_BUSINESS_ID = "default"
IST = timezone(timedelta(hours=5, minutes=30))  # India has no daylight saving, so a fixed offset is exact
WORKER_TRADES = ("carpenter", "electrician", "tiler", "mason", "painter", "polisher", "upholsterer", "helper", "other")
PAY_TYPES = ("daily", "monthly", "contract")
PAYOUT_PURPOSES = ("wage", "advance", "material", "travel", "other")
PAYOUT_METHODS = ("upi", "cash", "bank")

MATERIAL_CATEGORIES = ("wood", "plywood", "fabric", "foam", "hardware", "polish", "glue", "other")
MATERIAL_UNITS = ("piece", "sqft", "cft", "metre", "kg", "litre", "sheet", "set")
PAYMENT_METHODS = ("cash", "upi", "bank", "cheque")
ORDER_STATUSES = ("quote", "confirmed", "delivered", "cancelled")
ORDER_STAGES = ("not_started", "design", "cutting", "assembly", "upholstery", "polish", "ready", "delivered")

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS fw_materials (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    business_id TEXT NOT NULL,
    name TEXT NOT NULL,
    category TEXT NOT NULL DEFAULT 'other',
    unit TEXT NOT NULL DEFAULT 'piece',
    current_stock REAL NOT NULL DEFAULT 0,
    min_stock REAL NOT NULL DEFAULT 0,
    cost_per_unit_paise INTEGER NOT NULL DEFAULT 0,
    supplier TEXT,
    notes TEXT,
    archived INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fw_materials_business ON fw_materials(business_id);

CREATE TABLE IF NOT EXISTS fw_stock_moves (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    business_id TEXT NOT NULL,
    material_id INTEGER NOT NULL REFERENCES fw_materials(id),
    move_type TEXT NOT NULL,
    quantity REAL NOT NULL,
    unit_cost_paise INTEGER NOT NULL DEFAULT 0,
    order_id INTEGER REFERENCES fw_orders(id),
    note TEXT,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fw_moves_material ON fw_stock_moves(material_id);

CREATE TABLE IF NOT EXISTS fw_customers (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    business_id TEXT NOT NULL,
    name TEXT NOT NULL,
    phone TEXT,
    city TEXT,
    notes TEXT,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fw_customers_business ON fw_customers(business_id);

CREATE TABLE IF NOT EXISTS fw_orders (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    business_id TEXT NOT NULL,
    customer_id INTEGER NOT NULL REFERENCES fw_customers(id),
    title TEXT NOT NULL,
    total_paise INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'confirmed',
    stage TEXT NOT NULL DEFAULT 'not_started',
    due_date TEXT,
    notes TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fw_orders_business ON fw_orders(business_id);

CREATE TABLE IF NOT EXISTS fw_payments (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    business_id TEXT NOT NULL,
    order_id INTEGER NOT NULL REFERENCES fw_orders(id),
    amount_paise INTEGER NOT NULL,
    method TEXT NOT NULL DEFAULT 'cash',
    paid_on TEXT NOT NULL,
    note TEXT,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fw_payments_order ON fw_payments(order_id);

CREATE TABLE IF NOT EXISTS fw_workers (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    business_id TEXT NOT NULL,
    name TEXT NOT NULL,
    phone TEXT,
    trade TEXT NOT NULL DEFAULT 'helper',
    pay_type TEXT NOT NULL DEFAULT 'daily',
    rate_paise INTEGER NOT NULL DEFAULT 0,
    upi_id TEXT,
    active INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fw_workers_business ON fw_workers(business_id);

CREATE TABLE IF NOT EXISTS fw_payouts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    business_id TEXT NOT NULL,
    worker_id INTEGER REFERENCES fw_workers(id),
    payee_name TEXT,
    move_id INTEGER,
    advance_deducted_paise INTEGER NOT NULL DEFAULT 0,
    voided_at TEXT,
    voided_by INTEGER,
    void_reason TEXT,
    amount_paise INTEGER NOT NULL,
    purpose TEXT NOT NULL DEFAULT 'wage',
    method TEXT NOT NULL DEFAULT 'upi',
    utr TEXT,
    bill_no TEXT,
    bill_shop TEXT,
    order_id INTEGER REFERENCES fw_orders(id),
    paid_on TEXT NOT NULL,
    note TEXT,
    created_by INTEGER,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fw_payouts_business ON fw_payouts(business_id, paid_on);
CREATE INDEX IF NOT EXISTS idx_fw_payouts_worker ON fw_payouts(business_id, worker_id);
CREATE INDEX IF NOT EXISTS idx_fw_payouts_worker_date ON fw_payouts(worker_id, paid_on);
CREATE INDEX IF NOT EXISTS idx_fw_payments_business_date ON fw_payments(business_id, paid_on);
CREATE INDEX IF NOT EXISTS idx_fw_orders_business_status ON fw_orders(business_id, status);
CREATE UNIQUE INDEX IF NOT EXISTS uq_fw_payouts_utr_live ON fw_payouts(business_id, utr) WHERE utr IS NOT NULL AND voided_at IS NULL;
"""


def _csv_safe(value: Any) -> Any:
    """Stop spreadsheet formula injection: text starting with = + @ (or - not followed by a digit) is made plain text."""
    if isinstance(value, str) and value and (value[0] in "=+@\t" or (value[0] == "-" and not value[1:2].isdigit())):
        return "'" + value
    return value


_TABLES = {"fw_materials", "fw_stock_moves", "fw_customers", "fw_orders", "fw_payments", "fw_workers", "fw_payouts", "fw_users", "fw_sessions"}


def _cols(conn: sqlite3.Connection, table: str) -> dict[str, sqlite3.Row]:
    if table not in _TABLES:
        raise ValueError("unknown table")
    # Reviewed (bandit B608): whitelisted table name.
    return {r[1]: r for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}  # nosec B608


def _add_col(conn: sqlite3.Connection, table: str, col: str, decl: str) -> None:
    if col not in _cols(conn, table):
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {decl}")


def ensure_workshop_schema(conn: sqlite3.Connection) -> None:
    """Creates tables and upgrades older workshop databases in place (no data is lost)."""
    # Upgrade: before 2026-12-03 fw_payouts.worker_id was NOT NULL. Rebuild that table once, keeping rows.
    old = _cols(conn, "fw_payouts") if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='fw_payouts'").fetchone() else {}
    if old and old["worker_id"][3] == 1:  # column 3 of table_info = notnull
        keep = [c for c in old]
        conn.execute("DROP INDEX IF EXISTS uq_fw_payouts_utr")
        conn.execute("ALTER TABLE fw_payouts RENAME TO fw_payouts_old")
        conn.executescript(SCHEMA_SQL)
        if not all(c.isidentifier() for c in keep):  # names come from SQLite's own table_info
            raise RuntimeError("unexpected column name in fw_payouts")
        cols = ", ".join(keep)
        # Reviewed: column names are read from the database schema, never from a request.
        conn.execute(f"INSERT INTO fw_payouts ({cols}) SELECT {cols} FROM fw_payouts_old")  # nosec B608
        conn.execute("DROP TABLE fw_payouts_old")
        conn.commit()
    conn.executescript(SCHEMA_SQL + AUTH_SCHEMA)
    conn.execute("DROP INDEX IF EXISTS uq_fw_payouts_utr")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_fw_sessions_user ON fw_sessions(user_id)")
    _add_col(conn, "fw_stock_moves", "moved_on", "TEXT")
    _add_col(conn, "fw_stock_moves", "price_change_pct", "REAL")
    _add_col(conn, "fw_stock_moves", "created_by", "INTEGER")
    conn.execute("UPDATE fw_stock_moves SET moved_on = substr(created_at, 1, 10) WHERE moved_on IS NULL")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_fw_moves_business_date ON fw_stock_moves(business_id, moved_on)")
    for col, decl in [("voided_at", "TEXT"), ("voided_by", "INTEGER"), ("void_reason", "TEXT"), ("created_by", "INTEGER")]:
        _add_col(conn, "fw_payments", col, decl)
    conn.commit()


def ist_today() -> date:
    return datetime.now(IST).date()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def to_paise(amount: Decimal | float | int | None) -> int:
    if amount is None:
        return 0
    return int((Decimal(str(amount)) * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def to_rupees(paise: int | None) -> float:
    return round((paise or 0) / 100, 2)


def round_half_up(x: Decimal) -> int:
    return int(x.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def qty_value(qty: float | Decimal, cost_paise: int) -> Decimal:
    """Exact value of a quantity at a price, in (possibly fractional) paise. Round once, at the end."""
    return Decimal(str(qty)) * int(cost_paise)


_WRITE_LOCK = threading.Lock()
_LOCK_HOLDERS: set[int] = set()


def begin(conn: sqlite3.Connection) -> None:
    """Start a write transaction that locks the database for writing straight away, so two phones saving at the
    same instant are handled one after the other (found by testing: without it, 31 of 50 parallel ₹1,000 payments
    were accepted on a ₹10,000 order).
    Writers inside this server process queue on a lock first, so they hand over instantly instead of SQLite's
    sleep-and-retry (found by load testing: p95 rose to 5 s at 50 users without it). BEGIN IMMEDIATE still
    protects against any other process."""
    _WRITE_LOCK.acquire()
    try:
        conn.execute("BEGIN IMMEDIATE")
    except BaseException:
        _WRITE_LOCK.release()
        raise
    _LOCK_HOLDERS.add(id(conn))


def finish(conn: sqlite3.Connection) -> None:
    """Close a connection; if it was writing, roll back anything not committed and let the next writer in."""
    try:
        conn.close()
    finally:
        if id(conn) in _LOCK_HOLDERS:
            _LOCK_HOLDERS.discard(id(conn))
            _WRITE_LOCK.release()


def _qty(value: Decimal | float) -> float:
    return float(Decimal(str(value)).quantize(Decimal("0.001"), rounding=ROUND_HALF_UP))


# ----------------------------------------------------------------- input rules (shared by every request)
# Found by testing (Dec 2026): huge numbers crashed SQLite, sub-paisa amounts were saved as ₹0, nulls in edits
# crashed the server, hidden control characters and blank names were accepted, payments could be dated in the future.
MAX_MONEY = Decimal("1000000000")      # ₹100 crore per single entry
MAX_QTY = Decimal("10000000")
MAX_ID = 2**53
_BIDI = re.compile("[\u202a-\u202e\u2066-\u2069]")  # right-to-left override tricks


def _finite(v: Decimal | None) -> Decimal | None:
    if v is not None and not v.is_finite():
        raise ValueError("must be a normal number")
    return v


Money = Annotated[Decimal, Field(gt=0, le=MAX_MONEY, decimal_places=2), AfterValidator(_finite)]
MoneyOrZero = Annotated[Decimal, Field(ge=0, le=MAX_MONEY, decimal_places=2), AfterValidator(_finite)]
QtyOrZero = Annotated[Decimal, Field(ge=0, le=MAX_QTY, decimal_places=3), AfterValidator(_finite)]
Id = Annotated[int, Field(ge=1, le=MAX_ID)]
PathId = Annotated[int, Path(ge=1, le=MAX_ID)]
PHONE = r"^\+?[0-9][0-9 \-]{5,18}$"
UPI_ID = r"^[A-Za-z0-9._\-]{2,256}@[A-Za-z][A-Za-z0-9]{1,63}$"


def check_past_date(d: date | None) -> date | None:
    """Money can only be recorded for today or earlier (India date), and not before 2000."""
    if d is not None and not (date(2000, 1, 1) <= d <= ist_today()):
        raise ValueError("date must be today or earlier (and after 2000)")
    return d


def check_plan_date(d: date | None) -> date | None:
    if d is not None and not (date(2000, 1, 1) <= d <= date(2100, 12, 31)):
        raise ValueError("date out of range")
    return d


class Inp(BaseModel):
    """Base for all request bodies: trims spaces, ignores unknown fields, refuses hidden control characters,
    and refuses null for fields listed in not_null (edits)."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="ignore")
    not_null: ClassVar[tuple[str, ...]] = ()

    @field_validator("*", mode="after")
    @classmethod
    def _no_control_chars(cls, v: Any) -> Any:
        if isinstance(v, str) and (any(unicodedata.category(ch) == "Cc" for ch in v) or _BIDI.search(v)):
            raise ValueError("text contains hidden control characters")
        return v

    @model_validator(mode="after")
    def _no_nulls(self):
        for f in self.not_null:
            if f in self.model_fields_set and getattr(self, f) is None:
                raise ValueError(f"{f} cannot be empty")
        return self


class MaterialIn(Inp):
    name: str = Field(min_length=1, max_length=120)
    category: Literal[MATERIAL_CATEGORIES] = "other"  # type: ignore[valid-type]
    unit: Literal[MATERIAL_UNITS] = "piece"  # type: ignore[valid-type]
    opening_stock: QtyOrZero = Decimal("0")
    min_stock: QtyOrZero = Decimal("0")
    cost_per_unit: MoneyOrZero = Decimal("0")
    supplier: str | None = Field(default=None, max_length=120)
    notes: str | None = Field(default=None, max_length=500)


class MaterialUpdateIn(Inp):
    not_null = ("name", "category", "unit", "min_stock", "cost_per_unit", "archived")
    name: str | None = Field(default=None, min_length=1, max_length=120)
    category: Literal[MATERIAL_CATEGORIES] | None = None  # type: ignore[valid-type]
    unit: Literal[MATERIAL_UNITS] | None = None  # type: ignore[valid-type]
    min_stock: QtyOrZero | None = None
    cost_per_unit: MoneyOrZero | None = None
    supplier: str | None = Field(default=None, max_length=120)
    notes: str | None = Field(default=None, max_length=500)
    archived: bool | None = None


class ShopPaymentIn(Inp):
    """Pay the shop directly when material arrives (stops the inflated-bill / cash-split problem)."""
    amount: Money
    method: Literal[PAYOUT_METHODS] = "upi"  # type: ignore[valid-type]
    utr: str | None = Field(default=None, pattern=r"^\d{12}$")
    bill_no: str | None = Field(default=None, max_length=40)
    shop: str = Field(min_length=1, max_length=120)


class StockMoveIn(Inp):
    move_type: Literal["purchase", "use", "adjust"]
    # purchase/use: positive quantity. adjust: the NEW counted stock (physical count, 0 allowed).
    quantity: QtyOrZero
    unit_cost: MoneyOrZero | None = None
    order_id: Id | None = None
    note: str | None = Field(default=None, max_length=300)
    shop_payment: ShopPaymentIn | None = None


class VoidIn(Inp):
    reason: str = Field(min_length=3, max_length=200)


class CustomerIn(Inp):
    name: str = Field(min_length=1, max_length=120)
    phone: str | None = Field(default=None, max_length=20, pattern=PHONE)
    city: str | None = Field(default=None, max_length=80)
    notes: str | None = Field(default=None, max_length=500)


class OrderIn(Inp):
    customer_id: Id
    title: str = Field(min_length=1, max_length=200)
    total_amount: Money
    status: Literal[ORDER_STATUSES] = "confirmed"  # type: ignore[valid-type]
    due_date: date | None = None
    notes: str | None = Field(default=None, max_length=500)
    v_due = field_validator("due_date")(lambda cls, v: check_plan_date(v))


class OrderUpdateIn(Inp):
    not_null = ("title", "total_amount", "status", "stage")
    title: str | None = Field(default=None, min_length=1, max_length=200)
    total_amount: Money | None = None
    status: Literal[ORDER_STATUSES] | None = None  # type: ignore[valid-type]
    stage: Literal[ORDER_STAGES] | None = None  # type: ignore[valid-type]
    due_date: date | None = None
    notes: str | None = Field(default=None, max_length=500)
    v_due = field_validator("due_date")(lambda cls, v: check_plan_date(v))


class PaymentIn(Inp):
    amount: Money
    method: Literal[PAYMENT_METHODS] = "cash"  # type: ignore[valid-type]
    paid_on: date | None = None
    note: str | None = Field(default=None, max_length=300)
    v_paid = field_validator("paid_on")(lambda cls, v: check_past_date(v))


class WorkerIn(Inp):
    name: str = Field(min_length=1, max_length=120)
    phone: str | None = Field(default=None, max_length=20, pattern=PHONE)
    trade: Literal[WORKER_TRADES] = "helper"  # type: ignore[valid-type]
    pay_type: Literal[PAY_TYPES] = "daily"  # type: ignore[valid-type]
    rate: MoneyOrZero = Decimal("0")
    upi_id: str | None = Field(default=None, max_length=320, pattern=UPI_ID)


class WorkerUpdateIn(Inp):
    not_null = ("name", "trade", "pay_type", "rate", "active")
    name: str | None = Field(default=None, min_length=1, max_length=120)
    phone: str | None = Field(default=None, max_length=20, pattern=PHONE)
    trade: Literal[WORKER_TRADES] | None = None  # type: ignore[valid-type]
    pay_type: Literal[PAY_TYPES] | None = None  # type: ignore[valid-type]
    rate: MoneyOrZero | None = None
    upi_id: str | None = Field(default=None, max_length=320, pattern=UPI_ID)
    active: bool | None = None


class PayoutIn(Inp):
    worker_id: Id
    amount: Money
    purpose: Literal[PAYOUT_PURPOSES] = "wage"  # type: ignore[valid-type]
    method: Literal[PAYOUT_METHODS] = "upi"  # type: ignore[valid-type]
    # UPI reference number (UTR / UPI Ref No.) shown in every UPI app after paying: 12 digits.
    utr: str | None = Field(default=None, pattern=r"^\d{12}$")
    bill_no: str | None = Field(default=None, max_length=40)
    bill_shop: str | None = Field(default=None, max_length=120)
    order_id: Id | None = None
    paid_on: date | None = None
    note: str | None = Field(default=None, max_length=300)
    # Wages only: part of the pending advance taken back from this wage (not paid out now).
    deduct_advance: MoneyOrZero = Decimal("0")
    v_paid = field_validator("paid_on")(lambda cls, v: check_past_date(v))


# ----------------------------------------------------------------- row helpers
def _material(row: sqlite3.Row) -> dict[str, Any]:
    stock = row["current_stock"]
    return {
        "id": row["id"],
        "business_id": row["business_id"],
        "name": row["name"],
        "category": row["category"],
        "unit": row["unit"],
        "current_stock": stock,
        "min_stock": row["min_stock"],
        "cost_per_unit": to_rupees(row["cost_per_unit_paise"]),
        "stock_value": to_rupees(round_half_up(qty_value(stock, row["cost_per_unit_paise"]))),
        "is_low": stock <= row["min_stock"] and row["min_stock"] > 0,
        "supplier": row["supplier"],
        "notes": row["notes"],
        "archived": bool(row["archived"]),
        "updated_at": row["updated_at"],
    }


ORDER_SELECT = """
SELECT o.*, c.name AS customer_name, c.phone AS customer_phone,
       COALESCE((SELECT SUM(p.amount_paise) FROM fw_payments p WHERE p.order_id = o.id AND p.voided_at IS NULL), 0) AS paid_paise
FROM fw_orders o JOIN fw_customers c ON c.id = o.customer_id
"""


def _order(row: sqlite3.Row) -> dict[str, Any]:
    balance = row["total_paise"] - row["paid_paise"]
    return {
        "id": row["id"],
        "business_id": row["business_id"],
        "customer_id": row["customer_id"],
        "customer_name": row["customer_name"],
        "customer_phone": row["customer_phone"],
        "title": row["title"],
        "total_amount": to_rupees(row["total_paise"]),
        "paid_amount": to_rupees(row["paid_paise"]),
        "balance_due": to_rupees(balance),
        "status": row["status"],
        "stage": row["stage"],
        "due_date": row["due_date"],
        "notes": row["notes"],
        "created_at": row["created_at"],
    }


def _payout(row: sqlite3.Row) -> dict[str, Any]:
    has_proof = bool(row["utr"]) or bool(row["bill_no"]) or row["method"] == "bank"
    return {
        "id": row["id"],
        "worker_id": row["worker_id"],
        "worker_name": row["worker_name"],
        "is_shop": row["worker_id"] is None,
        "advance_deducted": to_rupees(row["advance_deducted_paise"]),
        "voided": row["voided_at"] is not None,
        "void_reason": row["void_reason"],
        "entered_by": row["entered_by"],
        "amount": to_rupees(row["amount_paise"]),
        "purpose": row["purpose"],
        "method": row["method"],
        "utr": row["utr"],
        "bill_no": row["bill_no"],
        "bill_shop": row["bill_shop"],
        "order_id": row["order_id"],
        "paid_on": row["paid_on"],
        "note": row["note"],
        "has_proof": has_proof,
    }


PAYOUT_SELECT = """SELECT p.*, COALESCE(w.name, p.payee_name) AS worker_name, u.display_name AS entered_by
FROM fw_payouts p LEFT JOIN fw_workers w ON w.id = p.worker_id LEFT JOIN fw_users u ON u.id = p.created_by"""
# Cancelled (voided) entries stay in the history but never count in totals: every money query filters
# "voided_at IS NULL".
PRICE_JUMP_PCT = 15.0


def advances_pending(conn: sqlite3.Connection, business_id: str, worker_id: int | None = None) -> dict[int, int]:
    """Advance given minus advance taken back from wages, per worker (paise). Cancelled entries ignored."""
    sql = """SELECT worker_id,
                    SUM(CASE WHEN purpose = 'advance' THEN amount_paise ELSE 0 END) - SUM(advance_deducted_paise) AS pending
             FROM fw_payouts WHERE business_id = ? AND worker_id IS NOT NULL AND voided_at IS NULL"""
    args: list[Any] = [business_id]
    if worker_id is not None:
        sql += " AND worker_id = ?"
        args.append(worker_id)
    return {r["worker_id"]: r["pending"] for r in conn.execute(sql + " GROUP BY worker_id", args).fetchall()}


def build_weekly_report(conn: sqlite3.Connection, business_id: str, end: date) -> dict[str, Any]:
    """Accurate 7-day report (end date included). Every number is computed from saved records;
    cancelled (voided) entries are never counted, but the number of cancellations is shown."""
    start = end - timedelta(days=6)
    s, e = start.isoformat(), end.isoformat()

    pay_rows = conn.execute(
        """SELECT method, SUM(amount_paise) AS t, COUNT(*) AS n FROM fw_payments
           WHERE business_id = ? AND voided_at IS NULL AND paid_on BETWEEN ? AND ? GROUP BY method""",
        (business_id, s, e),
    ).fetchall()
    money_in = sum(r["t"] for r in pay_rows)

    out_rows = conn.execute(
        """SELECT purpose, SUM(amount_paise) AS t, COUNT(*) AS n FROM fw_payouts p
            WHERE business_id = ? AND p.voided_at IS NULL AND paid_on BETWEEN ? AND ? GROUP BY purpose""",
        (business_id, s, e),
    ).fetchall()
    money_out = sum(r["t"] for r in out_rows)
    top_payees = conn.execute(
        """SELECT COALESCE(w.name, p.payee_name) AS name, SUM(p.amount_paise) AS t
            FROM fw_payouts p LEFT JOIN fw_workers w ON w.id = p.worker_id
            WHERE p.business_id = ? AND p.voided_at IS NULL AND p.paid_on BETWEEN ? AND ?
            GROUP BY COALESCE(CAST(p.worker_id AS TEXT), 'shop:' || lower(p.payee_name)) ORDER BY t DESC LIMIT 5""",
        (business_id, s, e),
    ).fetchall()
    no_proof = [_payout(r) for r in conn.execute(
        PAYOUT_SELECT + " WHERE p.business_id = ? AND p.voided_at IS NULL AND p.paid_on BETWEEN ? AND ? AND p.utr IS NULL AND p.bill_no IS NULL AND p.method != 'bank' ORDER BY p.amount_paise DESC",
        (business_id, s, e),
    ).fetchall()]
    voided_count = conn.execute(
        """SELECT (SELECT COUNT(*) FROM fw_payouts WHERE business_id = ? AND date(voided_at, '+330 minutes') BETWEEN ? AND ?)
                + (SELECT COUNT(*) FROM fw_payments WHERE business_id = ? AND date(voided_at, '+330 minutes') BETWEEN ? AND ?)""",
        (business_id, s, e, business_id, s, e),
    ).fetchone()[0]

    new_orders = conn.execute(
        "SELECT COUNT(*) AS n, COALESCE(SUM(total_paise), 0) AS t FROM fw_orders WHERE business_id = ? AND status IN ('confirmed','delivered') AND date(created_at, '+330 minutes') BETWEEN ? AND ?",
        (business_id, s, e),
    ).fetchone()
    orders = [_order(r) for r in conn.execute(
        ORDER_SELECT + " WHERE o.business_id = ? AND o.status IN ('confirmed','delivered')", (business_id,)
    ).fetchall()]
    dues = sorted([o for o in orders if o["balance_due"] > 0], key=lambda o: -o["balance_due"])
    overdue = [o for o in orders if o["status"] == "confirmed" and o["due_date"] and o["due_date"] < end.isoformat()]
    next_week = (end + timedelta(days=7)).isoformat()
    deliveries_next = [o for o in orders if o["status"] == "confirmed" and o["due_date"] and end.isoformat() <= o["due_date"] <= next_week]

    def week_value(move_type: str, sign: int) -> int:
        rows = conn.execute(
            "SELECT quantity, unit_cost_paise FROM fw_stock_moves WHERE business_id = ? AND move_type = ? AND moved_on BETWEEN ? AND ?",
            (business_id, move_type, s, e)).fetchall()
        return round_half_up(sum((qty_value(sign * r["quantity"], r["unit_cost_paise"]) for r in rows), Decimal(0)))

    bought, used = week_value("purchase", 1), week_value("use", -1)
    adjustments = []
    for r in conn.execute(
            """SELECT m.name, m.unit, sm.quantity, sm.unit_cost_paise, sm.moved_on, u.display_name AS entered_by
               FROM fw_stock_moves sm JOIN fw_materials m ON m.id = sm.material_id LEFT JOIN fw_users u ON u.id = sm.created_by
               WHERE sm.business_id = ? AND sm.move_type = 'adjust' AND sm.quantity != 0 AND sm.moved_on BETWEEN ? AND ?
               ORDER BY sm.quantity, sm.id""", (business_id, s, e)).fetchall():
        adjustments.append({"material": r["name"], "unit": r["unit"], "quantity": r["quantity"], "date": r["moved_on"],
                            "value_paise": round_half_up(qty_value(abs(r["quantity"]), r["unit_cost_paise"])), "entered_by": r["entered_by"]})
    lost_paise = sum(a["value_paise"] for a in adjustments if a["quantity"] < 0)
    found_paise = sum(a["value_paise"] for a in adjustments if a["quantity"] > 0)
    price_jumps = [
        {"material": r["name"], "unit": r["unit"], "new_price": to_rupees(r["unit_cost_paise"]),
         "change_pct": round(r["price_change_pct"], 1), "date": r["moved_on"]}
        for r in conn.execute(
            """SELECT m.name, m.unit, sm.unit_cost_paise, sm.price_change_pct, sm.moved_on FROM fw_stock_moves sm
               JOIN fw_materials m ON m.id = sm.material_id
               WHERE sm.business_id = ? AND sm.move_type = 'purchase' AND sm.price_change_pct >= ? AND sm.moved_on BETWEEN ? AND ?
               ORDER BY sm.price_change_pct DESC""",
            (business_id, PRICE_JUMP_PCT, s, e),
        ).fetchall()
    ]
    mats = [_material(r) for r in conn.execute(
        "SELECT * FROM fw_materials WHERE business_id = ? AND archived = 0", (business_id,)
    ).fetchall()]
    low = [m for m in mats if m["is_low"]]
    names = {r["id"]: r["name"] for r in conn.execute("SELECT id, name FROM fw_workers WHERE business_id = ?", (business_id,)).fetchall()}
    adv = sorted([(names.get(w, "?"), p) for w, p in advances_pending(conn, business_id).items() if p > 0], key=lambda x: -x[1])

    # Plain action points, made only from the numbers above (no guessing).
    actions: list[dict[str, Any]] = []
    for o in dues[:3]:
        actions.append({"type": "collect", "customer": o["customer_name"], "order": o["title"], "amount": o["balance_due"]})
    for o in overdue[:3]:
        actions.append({"type": "overdue_delivery", "customer": o["customer_name"], "order": o["title"], "due_date": o["due_date"]})
    for m in low[:3]:
        actions.append({"type": "buy", "material": m["name"], "left": m["current_stock"], "unit": m["unit"]})
    for j in price_jumps[:3]:
        actions.append({"type": "price_jump", "material": j["material"], "pct": j["change_pct"]})
    for a in [a for a in adjustments if a["quantity"] < 0][:3]:
        actions.append({"type": "stock_lost", "material": a["material"], "qty": abs(a["quantity"]), "unit": a["unit"],
                        "amount": to_rupees(a["value_paise"]), "by": a["entered_by"] or "?"})
    if no_proof:
        actions.append({"type": "no_proof", "count": len(no_proof), "amount": to_rupees(sum(to_paise(p["amount"]) for p in no_proof))})
    if voided_count:
        actions.append({"type": "voided", "count": voided_count})
    if money_out > money_in:
        actions.append({"type": "cash_negative", "amount": to_rupees(money_out - money_in)})

    return {
        "status": "ok",
        "period": {"start": s, "end": e},
        "money_in": {"total": to_rupees(money_in), "by_method": {r["method"]: to_rupees(r["t"]) for r in pay_rows}},
        "money_out": {"total": to_rupees(money_out), "by_purpose": {r["purpose"]: to_rupees(r["t"]) for r in out_rows},
                      "top_workers": [{"name": r["name"], "amount": to_rupees(r["t"])} for r in top_payees]},
        "net_cash": to_rupees(money_in - money_out),
        "new_orders": {"count": new_orders["n"], "value": to_rupees(new_orders["t"])},
        "dues": {"total": round(sum(o["balance_due"] for o in dues), 2),
                 "top": [{"customer": o["customer_name"], "order": o["title"], "amount": o["balance_due"]} for o in dues[:5]]},
        "deliveries": {"overdue": len(overdue), "next_7_days": len(deliveries_next)},
        "stock_adjustments": {"lost_value": to_rupees(lost_paise), "found_value": to_rupees(found_paise),
                              "items": [{**{k: v for k, v in a.items() if k != "value_paise"}, "value": to_rupees(a["value_paise"])} for a in adjustments]},
        "stock": {"bought_value": to_rupees(bought), "used_value": to_rupees(used),
                  "low": [{"name": m["name"], "left": m["current_stock"], "unit": m["unit"]} for m in low]},
        "price_jumps": price_jumps,
        "advances": {"total": to_rupees(sum(p for _, p in adv)), "workers": [{"name": n, "amount": to_rupees(p)} for n, p in adv[:5]]},
        "payouts_without_proof": no_proof,
        "voided_count": voided_count,
        "actions": actions,
    }


def create_workshop_router(get_conn: Callable[[], sqlite3.Connection], ip_of: Callable[[Any], str] | None = None) -> APIRouter:
    schema_ready = {"done": False}

    def conn_ready() -> sqlite3.Connection:
        conn = get_conn()
        if not schema_ready["done"]:
            ensure_workshop_schema(conn)
            schema_ready["done"] = True
        return conn

    auth_router, current_user, owner_only = build_auth(
        get_conn, lambda c: None if schema_ready["done"] else (ensure_workshop_schema(c), schema_ready.update(done=True)), ip_of)
    router = APIRouter(prefix="/api/v1/workshop", tags=["workshop"])
    User = Depends(current_user)
    Owner = Depends(owner_only)

    def fetch_material(conn: sqlite3.Connection, material_id: int, bid: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM fw_materials WHERE id = ? AND business_id = ?", (material_id, bid)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="material not found")
        return row

    def fetch_order(conn: sqlite3.Connection, order_id: int, bid: str) -> sqlite3.Row:
        row = conn.execute(ORDER_SELECT + " WHERE o.id = ? AND o.business_id = ?", (order_id, bid)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="order not found")
        return row

    def fetch_worker(conn: sqlite3.Connection, worker_id: int, bid: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM fw_workers WHERE id = ? AND business_id = ?", (worker_id, bid)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="worker not found")
        return row

    def guard_duplicates(fn):
        """Run an insert; if the database's unique rule on UPI reference fires (two phones, same UTR, same instant),
        answer 409 like the normal duplicate check instead of crashing."""
        try:
            return fn()
        except sqlite3.IntegrityError as exc:
            if "utr" in str(exc).lower():
                raise HTTPException(status_code=409, detail="duplicate utr: this UPI payment is already logged") from exc
            raise

    def build_update(fields: dict[str, Any], money: set[str], allowed: set[str]) -> tuple[list[str], list[Any]]:
        sets, values = [], []
        for key, value in fields.items():
            if key not in allowed or not key.isidentifier():  # column names come only from our own whitelist
                continue
            if key in money:
                sets.append(f"{key}_paise = ?" if key != "total_amount" else "total_paise = ?")
                values.append(to_paise(value))
            elif isinstance(value, bool):
                sets.append(f"{key} = ?")
                values.append(1 if value else 0)
            elif isinstance(value, date):
                sets.append(f"{key} = ?")
                values.append(value.isoformat())
            elif isinstance(value, Decimal):
                sets.append(f"{key} = ?")
                values.append(_qty(value))
            elif isinstance(value, str):
                sets.append(f"{key} = ?")
                values.append(value.strip())
            else:
                sets.append(f"{key} = ?")
                values.append(value)
        return sets, values

    # ------------------------------------------------------------- materials
    @router.get("/materials")
    def list_materials(include_archived: bool = Query(default=False), user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            sql = ("SELECT * FROM fw_materials WHERE business_id = ? ORDER BY category, name" if include_archived
                   else "SELECT * FROM fw_materials WHERE business_id = ? AND archived = 0 ORDER BY category, name")
            items = [_material(r) for r in conn.execute(sql, (user.business_id,)).fetchall()]
            return {"status": "ok", "count": len(items), "items": items}
        finally:
            finish(conn)

    @router.post("/materials", status_code=201)
    def create_material(payload: MaterialIn, user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            begin(conn)
            now = _now()
            cur = conn.execute(
                """INSERT INTO fw_materials (business_id, name, category, unit, current_stock, min_stock,
                       cost_per_unit_paise, supplier, notes, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (user.business_id, payload.name.strip(), payload.category, payload.unit, _qty(payload.opening_stock),
                 _qty(payload.min_stock), to_paise(payload.cost_per_unit), payload.supplier, payload.notes, now, now),
            )
            mid = cur.lastrowid
            if payload.opening_stock > 0:
                conn.execute(
                    """INSERT INTO fw_stock_moves (business_id, material_id, move_type, quantity, unit_cost_paise, note, created_at, moved_on)
                       VALUES (?, ?, 'opening', ?, ?, 'Opening stock', ?, ?)""",
                    (user.business_id, mid, _qty(payload.opening_stock), to_paise(payload.cost_per_unit), now, ist_today().isoformat()),
                )
            conn.commit()
            return {"status": "ok", "item": _material(fetch_material(conn, mid, user.business_id))}
        finally:
            finish(conn)

    @router.patch("/materials/{material_id}")
    def update_material(material_id: PathId, payload: MaterialUpdateIn, user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            begin(conn)
            fetch_material(conn, material_id, user.business_id)
            sets, values = build_update(payload.model_dump(exclude_unset=True), {"cost_per_unit"},
                                        {"name", "category", "unit", "min_stock", "cost_per_unit", "supplier", "notes", "archived"})
            if sets:
                # Reviewed (bandit B608): whitelisted columns, values bound.
                conn.execute(f"UPDATE fw_materials SET {', '.join(sets)}, updated_at = ? WHERE id = ?", (*values, _now(), material_id))  # nosec B608
                conn.commit()
            return {"status": "ok", "item": _material(fetch_material(conn, material_id, user.business_id))}
        finally:
            finish(conn)

    @router.post("/materials/{material_id}/moves", status_code=201)
    def add_stock_move(material_id: PathId, payload: StockMoveIn, user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            begin(conn)
            material = fetch_material(conn, material_id, user.business_id)
            if payload.order_id is not None:
                fetch_order(conn, payload.order_id, user.business_id)
            current = Decimal(str(material["current_stock"]))
            qty = payload.quantity
            if payload.move_type in ("purchase", "use") and qty <= 0:  # adjust may set stock to 0
                raise HTTPException(status_code=422, detail="quantity must be more than 0")
            if payload.move_type == "purchase":
                change = qty
            elif payload.move_type == "use":
                if qty > current:
                    raise HTTPException(status_code=422, detail=f"not enough stock: only {float(current)} {material['unit']} available")
                change = -qty
            else:
                change = qty - current
            new_stock = _qty(current + change)
            unit_cost = to_paise(payload.unit_cost) if payload.unit_cost is not None else material["cost_per_unit_paise"]
            old_cost = material["cost_per_unit_paise"]
            price_pct = None
            if payload.move_type == "purchase" and payload.unit_cost is not None and old_cost > 0:
                price_pct = round((unit_cost - old_cost) * 100 / old_cost, 1)
            if payload.shop_payment is not None:
                if payload.move_type != "purchase":
                    raise HTTPException(status_code=422, detail="shop payment only with a purchase")
                if payload.shop_payment.method == "upi" and not payload.shop_payment.utr:
                    raise HTTPException(status_code=422, detail="utr required: enter the 12-digit UPI reference number")
                if payload.shop_payment.utr and conn.execute(
                        "SELECT 1 FROM fw_payouts WHERE business_id = ? AND utr = ? AND voided_at IS NULL",
                        (user.business_id, payload.shop_payment.utr)).fetchone():
                    raise HTTPException(status_code=409, detail="duplicate utr: this UPI payment is already logged")
            now = _now()
            today = ist_today().isoformat()
            cur = conn.execute(
                """INSERT INTO fw_stock_moves (business_id, material_id, move_type, quantity, unit_cost_paise, order_id, note,
                       created_at, moved_on, price_change_pct, created_by)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (user.business_id, material_id, payload.move_type, _qty(change), unit_cost, payload.order_id,
                 payload.note, now, today, price_pct, user.id),
            )
            if payload.shop_payment is not None:
                sp = payload.shop_payment
                guard_duplicates(lambda: conn.execute(
                    """INSERT INTO fw_payouts (business_id, worker_id, payee_name, move_id, amount_paise, purpose, method, utr,
                           bill_no, bill_shop, paid_on, note, created_by, created_at)
                       VALUES (?, NULL, ?, ?, ?, 'material', ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (user.business_id, sp.shop.strip(), cur.lastrowid, to_paise(sp.amount), sp.method, sp.utr,
                     sp.bill_no.strip().upper() if sp.bill_no else None, sp.shop.strip(), today,
                     f"{material['name']}: {float(qty)} {material['unit']}", user.id, now),
                ))
            if payload.move_type == "purchase" and payload.unit_cost is not None:
                conn.execute("UPDATE fw_materials SET current_stock = ?, cost_per_unit_paise = ?, updated_at = ? WHERE id = ?",
                             (new_stock, unit_cost, now, material_id))
            else:
                conn.execute("UPDATE fw_materials SET current_stock = ?, updated_at = ? WHERE id = ?", (new_stock, now, material_id))
            conn.commit()
            return {"status": "ok", "move_id": cur.lastrowid, "price_change_pct": price_pct,
                    "price_warning": price_pct is not None and price_pct >= PRICE_JUMP_PCT,
                    "item": _material(fetch_material(conn, material_id, user.business_id))}
        finally:
            finish(conn)

    @router.get("/materials/{material_id}/moves")
    def list_stock_moves(material_id: PathId, limit: int = Query(default=100, ge=1, le=1000), user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            fetch_material(conn, material_id, user.business_id)
            rows = conn.execute("SELECT * FROM fw_stock_moves WHERE material_id = ? ORDER BY id DESC LIMIT ?", (material_id, limit)).fetchall()
            moves = [{"id": r["id"], "move_type": r["move_type"], "quantity": r["quantity"], "unit_cost": to_rupees(r["unit_cost_paise"]),
                      "order_id": r["order_id"], "note": r["note"], "date": r["moved_on"] or r["created_at"][:10]} for r in rows]
            return {"status": "ok", "count": len(moves), "moves": moves}
        finally:
            finish(conn)

    # ------------------------------------------------------------- customers
    @router.get("/customers")
    def list_customers(user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            items = [dict(r) for r in conn.execute("SELECT * FROM fw_customers WHERE business_id = ? ORDER BY name", (user.business_id,)).fetchall()]
            return {"status": "ok", "count": len(items), "items": items}
        finally:
            finish(conn)

    @router.post("/customers", status_code=201)
    def create_customer(payload: CustomerIn, user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            begin(conn)
            cur = conn.execute("INSERT INTO fw_customers (business_id, name, phone, city, notes, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                               (user.business_id, payload.name.strip(), payload.phone, payload.city, payload.notes, _now()))
            conn.commit()
            return {"status": "ok", "item": dict(conn.execute("SELECT * FROM fw_customers WHERE id = ?", (cur.lastrowid,)).fetchone())}
        finally:
            finish(conn)

    # ------------------------------------------------------------- orders
    @router.get("/orders")
    def list_orders(only_due: bool = Query(default=False), user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            items = [_order(r) for r in conn.execute(
                ORDER_SELECT + " WHERE o.business_id = ? AND o.status != 'cancelled' ORDER BY o.id DESC", (user.business_id,)).fetchall()]
            if only_due:
                items = [o for o in items if o["balance_due"] > 0 and o["status"] != "quote"]
            return {"status": "ok", "count": len(items), "items": items}
        finally:
            finish(conn)

    @router.post("/orders", status_code=201)
    def create_order(payload: OrderIn, user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            begin(conn)
            if conn.execute("SELECT 1 FROM fw_customers WHERE id = ? AND business_id = ?", (payload.customer_id, user.business_id)).fetchone() is None:
                raise HTTPException(status_code=404, detail="customer not found")
            now = _now()
            cur = conn.execute(
                """INSERT INTO fw_orders (business_id, customer_id, title, total_paise, status, due_date, notes, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (user.business_id, payload.customer_id, payload.title.strip(), to_paise(payload.total_amount), payload.status,
                 payload.due_date.isoformat() if payload.due_date else None, payload.notes, now, now),
            )
            conn.commit()
            return {"status": "ok", "item": _order(fetch_order(conn, cur.lastrowid, user.business_id))}
        finally:
            finish(conn)

    @router.get("/orders/{order_id}")
    def get_order(order_id: PathId, user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            order = _order(fetch_order(conn, order_id, user.business_id))
            order["payments"] = [{"id": p["id"], "amount": to_rupees(p["amount_paise"]), "method": p["method"], "paid_on": p["paid_on"], "note": p["note"],
                                  "voided": p["voided_at"] is not None}
                                 for p in conn.execute("SELECT * FROM fw_payments WHERE order_id = ? ORDER BY paid_on, id", (order_id,)).fetchall()]
            return {"status": "ok", "item": order}
        finally:
            finish(conn)

    @router.patch("/orders/{order_id}")
    def update_order(order_id: PathId, payload: OrderUpdateIn, user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            begin(conn)
            existing = fetch_order(conn, order_id, user.business_id)
            fields = payload.model_dump(exclude_unset=True)
            if user.role != "owner" and ({"total_amount", "status"} & set(fields)):
                # Found by testing: staff could lower what a customer owes (and keep the difference in cash).
                raise HTTPException(status_code=403, detail="only the owner can change an order's total or status")
            if "total_amount" in fields and to_paise(fields["total_amount"]) < existing["paid_paise"]:
                raise HTTPException(status_code=422, detail="total cannot be less than the amount already paid")
            sets, values = build_update(fields, {"total_amount"}, {"title", "total_amount", "status", "stage", "due_date", "notes"})
            if sets:
                # Reviewed (bandit B608): whitelisted columns, values bound.
                conn.execute(f"UPDATE fw_orders SET {', '.join(sets)}, updated_at = ? WHERE id = ?", (*values, _now(), order_id))  # nosec B608
                conn.commit()
            return {"status": "ok", "item": _order(fetch_order(conn, order_id, user.business_id))}
        finally:
            finish(conn)

    @router.post("/orders/{order_id}/payments", status_code=201)
    def add_payment(order_id: PathId, payload: PaymentIn, user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            begin(conn)
            order = fetch_order(conn, order_id, user.business_id)
            if order["status"] == "cancelled":
                raise HTTPException(status_code=422, detail="cannot take payment on a cancelled order")
            if order["status"] == "quote":
                raise HTTPException(status_code=422, detail="confirm the order first: a quote cannot take payments")
            amount = to_paise(payload.amount)
            balance = order["total_paise"] - order["paid_paise"]
            if amount > balance:
                raise HTTPException(status_code=422, detail=f"payment is more than the balance due (Rs {to_rupees(balance)})")
            conn.execute("INSERT INTO fw_payments (business_id, order_id, amount_paise, method, paid_on, note, created_at, created_by) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                         (user.business_id, order_id, amount, payload.method, (payload.paid_on or ist_today()).isoformat(), payload.note, _now(), user.id))
            conn.commit()
            return {"status": "ok", "item": _order(fetch_order(conn, order_id, user.business_id))}
        finally:
            finish(conn)

    @router.get("/payments")
    def list_payments(limit: int = Query(default=100, ge=1, le=1000), user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            rows = conn.execute(
                """SELECT p.*, o.title AS order_title, c.name AS customer_name, u.display_name AS entered_by
                   FROM fw_payments p JOIN fw_orders o ON o.id = p.order_id JOIN fw_customers c ON c.id = o.customer_id
                   LEFT JOIN fw_users u ON u.id = p.created_by
                   WHERE p.business_id = ? ORDER BY p.paid_on DESC, p.id DESC LIMIT ?""", (user.business_id, limit)).fetchall()
            items = [{"id": r["id"], "order_id": r["order_id"], "order_title": r["order_title"], "customer_name": r["customer_name"],
                      "amount": to_rupees(r["amount_paise"]), "method": r["method"], "paid_on": r["paid_on"], "note": r["note"],
                      "entered_by": r["entered_by"], "voided": r["voided_at"] is not None, "void_reason": r["void_reason"]} for r in rows]
            return {"status": "ok", "count": len(items), "items": items}
        finally:
            finish(conn)

    # ------------------------------------------------------------- workers & payouts
    @router.get("/workers")
    def list_workers(user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            month_start = ist_today().replace(day=1).isoformat()
            rows = conn.execute(
                """SELECT w.*, COALESCE((SELECT SUM(amount_paise) FROM fw_payouts p WHERE p.worker_id = w.id AND p.paid_on >= ? AND p.voided_at IS NULL), 0) AS month_paise
                   FROM fw_workers w WHERE w.business_id = ? ORDER BY w.active DESC, w.name""", (month_start, user.business_id)).fetchall()
            adv = advances_pending(conn, user.business_id)
            items = [{"id": r["id"], "name": r["name"], "phone": r["phone"], "trade": r["trade"], "pay_type": r["pay_type"],
                      "rate": to_rupees(r["rate_paise"]), "upi_id": r["upi_id"], "active": bool(r["active"]),
                      "paid_this_month": to_rupees(r["month_paise"]), "advance_pending": to_rupees(adv.get(r["id"], 0))} for r in rows]
            return {"status": "ok", "count": len(items), "items": items}
        finally:
            finish(conn)

    @router.post("/workers", status_code=201)
    def create_worker(payload: WorkerIn, user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            begin(conn)
            cur = conn.execute(
                "INSERT INTO fw_workers (business_id, name, phone, trade, pay_type, rate_paise, upi_id, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (user.business_id, payload.name.strip(), payload.phone, payload.trade, payload.pay_type, to_paise(payload.rate), payload.upi_id, _now()))
            conn.commit()
            return {"status": "ok", "id": cur.lastrowid}
        finally:
            finish(conn)

    @router.patch("/workers/{worker_id}")
    def update_worker(worker_id: PathId, payload: WorkerUpdateIn, user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            begin(conn)
            fetch_worker(conn, worker_id, user.business_id)
            sets, values = build_update(payload.model_dump(exclude_unset=True), {"rate"},
                                        {"name", "phone", "trade", "pay_type", "rate", "upi_id", "active"})
            if sets:
                # Reviewed (bandit B608): whitelisted columns, values bound.
                conn.execute(f"UPDATE fw_workers SET {', '.join(sets)} WHERE id = ?", (*values, worker_id))  # nosec B608
                conn.commit()
            return {"status": "ok"}
        finally:
            finish(conn)

    @router.get("/payouts")
    def list_payouts(worker_id: int | None = Query(default=None, ge=1, le=MAX_ID), limit: int = Query(default=100, ge=1, le=1000),
                     user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            sql, args = PAYOUT_SELECT + " WHERE p.business_id = ?", [user.business_id]
            if worker_id is not None:
                sql += " AND p.worker_id = ?"
                args.append(worker_id)
            items = [_payout(r) for r in conn.execute(sql + " ORDER BY p.paid_on DESC, p.id DESC LIMIT ?", (*args, limit)).fetchall()]
            return {"status": "ok", "count": len(items), "items": items}
        finally:
            finish(conn)

    @router.post("/payouts", status_code=201)
    def create_payout(payload: PayoutIn, user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            begin(conn)
            worker = fetch_worker(conn, payload.worker_id, user.business_id)
            if not worker["active"]:
                raise HTTPException(status_code=422, detail="this worker is marked inactive")
            if payload.order_id is not None:
                fetch_order(conn, payload.order_id, user.business_id)
            if payload.method == "upi" and not payload.utr:
                raise HTTPException(status_code=422, detail="utr required: enter the 12-digit UPI reference number")
            if payload.deduct_advance > 0:
                if payload.purpose != "wage":
                    raise HTTPException(status_code=422, detail="advance can only be taken back from wages")
                pending = advances_pending(conn, user.business_id, payload.worker_id).get(payload.worker_id, 0)
                if to_paise(payload.deduct_advance) > pending:
                    raise HTTPException(status_code=422, detail=f"deduction is more than the pending advance (Rs {to_rupees(pending)})")
            if payload.utr and conn.execute("SELECT 1 FROM fw_payouts WHERE business_id = ? AND utr = ? AND voided_at IS NULL", (user.business_id, payload.utr)).fetchone():
                raise HTTPException(status_code=409, detail="duplicate utr: this UPI payment is already logged")
            bill_no = payload.bill_no.strip().upper() if payload.bill_no else None
            shop = payload.bill_shop.strip() if payload.bill_shop else None
            if bill_no and conn.execute(
                "SELECT 1 FROM fw_payouts WHERE business_id = ? AND voided_at IS NULL AND bill_no = ? AND lower(COALESCE(bill_shop,'')) = lower(?)",
                (user.business_id, bill_no, shop or ""),
            ).fetchone():
                raise HTTPException(status_code=409, detail="duplicate bill: this bill number from this shop is already logged")
            cur = guard_duplicates(lambda: conn.execute(
                """INSERT INTO fw_payouts (business_id, worker_id, amount_paise, purpose, method, utr, bill_no, bill_shop, order_id, paid_on,
                       note, created_by, created_at, advance_deducted_paise)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (user.business_id, payload.worker_id, to_paise(payload.amount), payload.purpose, payload.method, payload.utr, bill_no, shop,
                 payload.order_id, (payload.paid_on or ist_today()).isoformat(), payload.note, user.id, _now(), to_paise(payload.deduct_advance))))
            conn.commit()
            return {"status": "ok", "item": _payout(conn.execute(PAYOUT_SELECT + " WHERE p.id = ?", (cur.lastrowid,)).fetchone())}
        finally:
            finish(conn)

    # ------------------------------------------------------------- home + report
    @router.get("/summary")
    def summary(user: CurrentUser = User) -> dict[str, Any]:
        """The 6 numbers on the Home screen."""
        conn = conn_ready()
        try:
            bid = user.business_id
            today = ist_today()
            week_start = (today - timedelta(days=6)).isoformat()
            orders = [_order(r) for r in conn.execute(
                ORDER_SELECT + " WHERE o.business_id = ? AND o.status IN ('confirmed','delivered')", (bid,)).fetchall()]
            dues = [o for o in orders if o["balance_due"] > 0]
            received = conn.execute("SELECT COALESCE(SUM(amount_paise),0) FROM fw_payments WHERE business_id = ? AND voided_at IS NULL AND paid_on >= ?", (bid, week_start)).fetchone()[0]
            paid_out = conn.execute("SELECT COALESCE(SUM(amount_paise),0) FROM fw_payouts WHERE business_id = ? AND voided_at IS NULL AND paid_on >= ?", (bid, week_start)).fetchone()[0]
            mats = [_material(r) for r in conn.execute("SELECT * FROM fw_materials WHERE business_id = ? AND archived = 0", (bid,)).fetchall()]
            low = [m for m in mats if m["is_low"]]
            in_week = (today + timedelta(days=7)).isoformat()
            deliveries = [o for o in orders if o["status"] == "confirmed" and o["due_date"] and o["due_date"] <= in_week]
            overdue = [o for o in deliveries if o["due_date"] < today.isoformat()]
            return {
                "status": "ok",
                "as_of": today.isoformat(),
                "total_due": round(sum(o["balance_due"] for o in dues), 2),
                "orders_with_dues": len(dues),
                "received_7d": to_rupees(received),
                "paid_out_7d": to_rupees(paid_out),
                "net_7d": to_rupees(received - paid_out),
                "low_stock_count": len(low),
                "low_stock": low,
                "stock_value": to_rupees(sum(to_paise(m["stock_value"]) for m in mats)),
                "deliveries_due_7d": len(deliveries),
                "deliveries_overdue": len(overdue),
            }
        finally:
            finish(conn)

    @router.get("/reports/weekly")
    def weekly_report(end: date | None = Query(default=None), user: CurrentUser = User) -> dict[str, Any]:
        conn = conn_ready()
        try:
            if end is not None and not (date(2000, 1, 7) <= end <= date(2100, 12, 31)):
                raise HTTPException(status_code=422, detail="date out of range")
            return build_weekly_report(conn, user.business_id, end or ist_today())
        finally:
            finish(conn)

    # ------------------------------------------------------------- corrections (owner only)
    # Nothing is ever deleted. A wrong entry is "cancelled" with a reason: it stays visible, crossed out,
    # stops counting in totals, and shows up in the weekly report.
    def void_row(table: str, row_id: int, reason: str, user: CurrentUser) -> None:
        if table not in ("fw_payments", "fw_payouts"):
            raise ValueError("unknown table")
        conn = conn_ready()
        try:
            begin(conn)
            # Reviewed (bandit B608): table is one of two constants.
            row = conn.execute(f"SELECT id, voided_at FROM {table} WHERE id = ? AND business_id = ?", (row_id, user.business_id)).fetchone()  # nosec B608
            if row is None:
                raise HTTPException(status_code=404, detail="entry not found")
            if row["voided_at"]:
                raise HTTPException(status_code=409, detail="already cancelled")
            # Reviewed (bandit B608): table is one of two constants.
            conn.execute(f"UPDATE {table} SET voided_at = ?, voided_by = ?, void_reason = ? WHERE id = ?",  # nosec B608
                         (_now(), user.id, reason.strip(), row_id))
            conn.commit()
        finally:
            finish(conn)

    @router.post("/payments/{payment_id}/void")
    def void_payment(payment_id: PathId, payload: VoidIn, user: CurrentUser = Owner) -> dict[str, Any]:
        void_row("fw_payments", payment_id, payload.reason, user)
        return {"status": "ok"}

    @router.post("/payouts/{payout_id}/void")
    def void_payout(payout_id: PathId, payload: VoidIn, user: CurrentUser = Owner) -> dict[str, Any]:
        void_row("fw_payouts", payout_id, payload.reason, user)
        return {"status": "ok"}

    # ------------------------------------------------------------- export for the accountant
    @router.get("/export.csv")
    def export_month(month: str = Query(pattern=r"^\d{4}-(0[1-9]|1[0-2])$"), user: CurrentUser = Owner) -> Response:
        """One CSV for the month: money in, money out and material bought. Opens in Excel / Google Sheets."""
        start = f"{month}-01"
        y, m = int(month[:4]), int(month[5:])
        if not 2000 <= y <= 2100:
            raise HTTPException(status_code=422, detail="month out of range")
        end = (date(y + (m == 12), m % 12 + 1, 1) - timedelta(days=1)).isoformat()
        conn = conn_ready()
        try:
            bid = user.business_id
            rows: list[list[Any]] = []
            for r in conn.execute(
                """SELECT p.paid_on, c.name AS party, o.title AS details, p.method, p.amount_paise, p.voided_at, p.void_reason
                   FROM fw_payments p JOIN fw_orders o ON o.id = p.order_id JOIN fw_customers c ON c.id = o.customer_id
                   WHERE p.business_id = ? AND p.paid_on BETWEEN ? AND ? ORDER BY p.paid_on, p.id""", (bid, start, end)).fetchall():
                rows.append([r["paid_on"], "Money in (customer)", r["party"], r["details"], r["method"], "",
                             f"{r['amount_paise'] / 100:.2f}", "CANCELLED: " + r["void_reason"] if r["voided_at"] else ""])
            for r in conn.execute(
                PAYOUT_SELECT + " WHERE p.business_id = ? AND p.paid_on BETWEEN ? AND ? ORDER BY p.paid_on, p.id", (bid, start, end)).fetchall():
                ref = r["utr"] and f"UTR {r['utr']}" or (r["bill_no"] and f"Bill {r['bill_no']} {r['bill_shop'] or ''}".strip()) or ""
                details = r["purpose"] + (f" (advance taken back {r['advance_deducted_paise'] / 100:.2f})" if r["advance_deducted_paise"] else "")
                rows.append([r["paid_on"], "Money out", r["worker_name"], details, r["method"], ref,
                             f"-{r['amount_paise'] / 100:.2f}", "CANCELLED: " + r["void_reason"] if r["voided_at"] else ""])
            for r in conn.execute(
                """SELECT sm.moved_on, m.name, m.unit, sm.quantity, sm.unit_cost_paise FROM fw_stock_moves sm
                   JOIN fw_materials m ON m.id = sm.material_id
                   WHERE sm.business_id = ? AND sm.move_type = 'purchase' AND sm.moved_on BETWEEN ? AND ? ORDER BY sm.moved_on, sm.id""",
                (bid, start, end)).fetchall():
                rows.append([r["moved_on"], "Material bought (stock)", r["name"], f"{r['quantity']} {r['unit']} @ {r['unit_cost_paise'] / 100:.2f}",
                             "", "", f"{r['quantity'] * r['unit_cost_paise'] / 100:.2f}", "stock record, not a payment"])
            rows.sort(key=lambda x: x[0])
            buf = io.StringIO()
            w = csv.writer(buf)
            w.writerow(["Date", "Type", "Party", "Details", "Method", "Reference", "Amount (Rs)", "Note"])
            for row in rows:
                # Stop spreadsheet formula injection: text starting with = + - @ is made plain text.
                w.writerow([_csv_safe(c) for c in row])
            return Response(content="\ufeff" + buf.getvalue(), media_type="text/csv; charset=utf-8",
                            headers={"Content-Disposition": f'attachment; filename="workshop-{month}.csv"', "Cache-Control": "no-store"})
        finally:
            finish(conn)

    outer = APIRouter()
    outer.include_router(auth_router)
    outer.include_router(router)
    return outer
