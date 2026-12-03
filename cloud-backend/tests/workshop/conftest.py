"""Shared fixtures for the Accord Workshop test suite + a reporting hook.

Set WS_REPORT=/path/results.json to save every test's outcome (used to build the Excel test report).
Run:  cd cloud-backend && python -m pytest tests/workshop -q
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[2]
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

W = "/api/v1/workshop"
PASSWORD = "Correct-Horse-91"

CATEGORY = {
    "test_ws_unit": "Unit",
    "test_ws_api": "Integration (API)",
    "test_ws_server": "Integration (server)",
    "test_ws_security": "Security (DAST)",
    "test_ws_fuzz": "Security (fuzzing)",
    "test_ws_concurrency": "Reliability (concurrency)",
    "test_ws_config": "Deployment / config",
    "test_ws_simulation": "Simulation (business E2E)",
}


# ------------------------------------------------------------------ fixtures
@pytest.fixture(autouse=True)
def fast_hashing(request, monkeypatch):
    """PBKDF2 at 1,000 rounds in tests for speed (real value stays 310,000). Opt out with @pytest.mark.real_crypto."""
    if request.node.get_closest_marker("real_crypto") is None:
        from routes import workshop_auth
        monkeypatch.setattr(workshop_auth, "PBKDF2_ROUNDS", 1000)
        if hasattr(workshop_auth, "_DUMMY_HASH"):
            monkeypatch.setattr(workshop_auth, "_DUMMY_HASH", workshop_auth.hash_password("dummy-password-x"))


def make_conn_factory(db_path: Path):
    def get_conn() -> sqlite3.Connection:
        conn = sqlite3.connect(db_path, timeout=15.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.execute("PRAGMA busy_timeout = 5000;")
        return conn
    return get_conn


def seed_users(get_conn, users=None) -> None:
    from routes import workshop_auth
    from routes.workshop_routes import ensure_workshop_schema
    users = users or [("shop-a", "owner_a", "owner"), ("shop-a", "staff_a", "staff"), ("shop-b", "owner_b", "owner")]
    conn = get_conn()
    ensure_workshop_schema(conn)
    for bid, username, role in users:
        conn.execute(
            "INSERT INTO fw_users (business_id, username, display_name, password_hash, role, created_at) VALUES (?, ?, ?, ?, ?, '2026-01-01')",
            (bid, username, username.replace("_", " ").title(), workshop_auth.hash_password(PASSWORD), role),
        )
    conn.commit()
    conn.close()


@pytest.fixture()
def server(tmp_path, monkeypatch):
    """The real slim server app (all middleware), on a temp database, with a temp built-app folder."""
    static = tmp_path / "static"
    (static / "assets").mkdir(parents=True)
    (static / "workshop").mkdir()
    (static / "workshop.html").write_text("<!doctype html><title>Workshop</title><div id=root></div>")
    (static / "assets" / "app.js").write_text("console.log('ok')")
    (static / "workshop" / "manifest.webmanifest").write_text("{}")
    db = tmp_path / "workshop.db"
    monkeypatch.setenv("WORKSHOP_DB_PATH", str(db))
    monkeypatch.setenv("WORKSHOP_STATIC_DIR", str(static))
    import importlib

    import workshop_server
    importlib.reload(workshop_server)
    seed_users(workshop_server.get_conn)
    workshop_server.db_path = db
    return workshop_server


def login_client(app, username="owner_a", password=PASSWORD, headers=None):
    from fastapi.testclient import TestClient
    c = TestClient(app, raise_server_exceptions=False, headers=headers or {})
    r = c.post(f"{W}/auth/login", json={"username": username, "password": password})
    assert r.status_code == 200, r.text
    return c


@pytest.fixture()
def owner(server):
    return login_client(server.app, "owner_a")


@pytest.fixture()
def staff(server):
    return login_client(server.app, "staff_a")


@pytest.fixture()
def other_owner(server):
    return login_client(server.app, "owner_b")


@pytest.fixture()
def anon(server):
    from fastapi.testclient import TestClient
    return TestClient(server.app, raise_server_exceptions=False)


# ------------------------------------------------------------------ reporting hook
_RESULTS: list[dict] = []


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    outcome = yield
    rep = outcome.get_result()
    if rep.when == "call" or (rep.when == "setup" and rep.outcome != "passed"):
        module = item.module.__name__.split(".")[-1]
        doc = (item.function.__doc__ or "").strip().split("\n")[0]
        msg = ""
        if rep.outcome != "passed":
            msg = str(rep.longreprtext).strip().splitlines()[-1][:400] if rep.longreprtext else ""
        _RESULTS.append({
            "id": item.nodeid.split("::", 1)[-1],
            "module": module,
            "category": CATEGORY.get(module, "Other"),
            "description": doc,
            "outcome": rep.outcome,
            "duration_s": round(rep.duration, 3),
            "message": msg,
        })


def pytest_sessionfinish(session, exitstatus):
    path = os.getenv("WS_REPORT")
    if path:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_text(json.dumps({"finished": time.strftime("%Y-%m-%d %H:%M:%S"), "results": _RESULTS}, indent=1, ensure_ascii=False))


def pytest_configure(config):
    config.addinivalue_line("markers", "real_crypto: use the real PBKDF2 round count")
    config.addinivalue_line("markers", "slow: long-running test")
