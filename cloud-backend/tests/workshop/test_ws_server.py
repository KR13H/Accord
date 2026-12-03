"""The slim server used for hosting: security headers, no API docs, rate limits, health check."""
import importlib

import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def server(tmp_path, monkeypatch):
    monkeypatch.setenv("WORKSHOP_DB_PATH", str(tmp_path / "w.db"))
    import workshop_server
    importlib.reload(workshop_server)
    return workshop_server


def test_health_and_no_docs(server):
    c = TestClient(server.app)
    assert c.get("/healthz").json() == {"status": "ok"}
    for path in ["/docs", "/redoc", "/openapi.json"]:
        assert c.get(path).status_code == 404


def test_security_headers_and_no_cache(server):
    r = TestClient(server.app).get("/api/v1/workshop/summary")
    assert r.status_code == 401
    assert "default-src 'self'" in r.headers["content-security-policy"]
    assert r.headers["x-frame-options"] == "DENY"
    assert r.headers["cache-control"] == "no-store"


def test_login_rate_limit(server, monkeypatch):
    monkeypatch.setitem(server.RATE_LIMITS, "login", (3, 60))
    c = TestClient(server.app)
    codes = [c.post("/api/v1/workshop/auth/login", json={"username": "nobody", "password": "x"}).status_code for _ in range(5)]
    assert codes[:3] == [401, 401, 401] and codes[3:] == [429, 429]
