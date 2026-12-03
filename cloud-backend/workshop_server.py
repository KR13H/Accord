"""Accord Workshop – small standalone server (for free hosting).

Runs ONLY the workshop app: no old Accord modules, no Redis/Celery/Ollama. Uses its own SQLite file,
so the old ledger.db (and its test data) never goes to the server.

Run:  WORKSHOP_DB_PATH=./workshop.db uvicorn workshop_server:app --port 8000
Env:
  WORKSHOP_DB_PATH     path of the SQLite file (default: ./workshop.db next to this file)
  WORKSHOP_STATIC_DIR  folder with the built app (friday-insights/dist). If set, the app is served too.
  WORKSHOP_TRUST_PROXY 1 = trust X-Forwarded-For from the reverse proxy (Caddy) for client IPs
  WORKSHOP_COOKIE_SECURE 1 = always mark the login cookie Secure (set this in production)
  WORKSHOP_MAX_BODY    largest request body in bytes (default 65536)

Start with:  uvicorn workshop_server:app --ws none   (the old repo has a 'websockets' folder that confuses uvicorn's
             auto-detection; the Workshop app needs no websockets.)
"""
from __future__ import annotations

import os
import sqlite3
import threading
import time
from collections import defaultdict, deque
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from routes.workshop_routes import create_workshop_router

DB_PATH = os.getenv("WORKSHOP_DB_PATH", str(Path(__file__).with_name("workshop.db")))
STATIC_DIR = os.getenv("WORKSHOP_STATIC_DIR", "")
TRUST_PROXY = os.getenv("WORKSHOP_TRUST_PROXY", "") == "1"

# Limits per client IP. Login has its own tighter limit on top of the per-account lockout.
def _rate(env: str, default: tuple[int, int]) -> tuple[int, int]:
    value = os.getenv(env, "")
    if value:
        n, secs = value.split("/")
        return int(n), int(secs)
    return default


# (requests, seconds) per client IP; override with e.g. WORKSHOP_RATE_LOGIN=60/60 for a demo day.
RATE_LIMITS = {"login": _rate("WORKSHOP_RATE_LOGIN", (10, 60)), "api": _rate("WORKSHOP_RATE_API", (240, 60))}
MAX_BODY = int(os.getenv("WORKSHOP_MAX_BODY", "65536"))  # the biggest real request is about 1 KB


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=15.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA busy_timeout = 15000;")  # wait up to 15 s for another writer instead of failing
    return conn


class RateLimiter:
    def __init__(self) -> None:
        self.hits: dict[tuple[str, str], deque] = defaultdict(deque)
        self.lock = threading.Lock()

    def allow(self, bucket: str, key: str) -> bool:
        limit, window = RATE_LIMITS[bucket]
        now = time.monotonic()
        with self.lock:
            q = self.hits[(bucket, key)]
            while q and now - q[0] > window:
                q.popleft()
            if len(q) >= limit:
                return False
            q.append(now)
            if len(self.hits) > 50_000:  # keep memory small
                self.hits = defaultdict(deque, {k: v for k, v in self.hits.items() if v and now - v[-1] <= 60})
            return True


limiter = RateLimiter()

SECURITY_HEADERS = {
    "Content-Security-Policy": (
        "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
        "connect-src 'self'; font-src 'self'; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"
    ),
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Permissions-Policy": "camera=(), microphone=(), geolocation=(), payment=(), usb=()",
    "Cross-Origin-Opener-Policy": "same-origin",
    "X-Robots-Tag": "noindex, nofollow",
}


def client_ip(request: Request) -> str:
    if TRUST_PROXY:
        fwd = request.headers.get("x-forwarded-for", "")
        if fwd:
            return fwd.split(",")[-1].strip()  # last entry = added by our own proxy; earlier ones can be faked
    return request.client.host if request.client else "unknown"


class BodyLimit:
    """Refuse oversized request bodies inside the app too (not only in Caddy), before anything reads them."""

    def __init__(self, app, max_bytes: int) -> None:
        self.app, self.max_bytes = app, max_bytes

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and scope["method"] in ("POST", "PUT", "PATCH"):
            headers = dict(scope.get("headers") or [])
            length = headers.get(b"content-length")
            status = None
            if length is None and headers.get(b"transfer-encoding"):
                status, detail = 411, "content-length required"
            elif length is not None and (not length.isdigit() or int(length) > self.max_bytes):
                status, detail = 413, "request too large"
            if status:
                resp = JSONResponse({"detail": detail}, status_code=status, headers=SECURITY_HEADERS)
                await resp(scope, receive, send)
                return
        await self.app(scope, receive, send)


def create_app() -> FastAPI:
    # No public API docs: nothing to explore for strangers.
    app = FastAPI(title="Accord Workshop", docs_url=None, redoc_url=None, openapi_url=None)

    @app.middleware("http")
    async def guard(request: Request, call_next):
        path = request.url.path
        if path.startswith("/api/"):
            bucket = "login" if path.endswith("/auth/login") else "api"
            if not limiter.allow(bucket, client_ip(request)):
                return JSONResponse({"detail": "too many requests, slow down"}, status_code=429,
                                    headers={**SECURITY_HEADERS, "Retry-After": "60"})
        response = await call_next(request)
        for k, v in SECURITY_HEADERS.items():
            response.headers.setdefault(k, v)
        if path.startswith("/api/"):
            response.headers["Cache-Control"] = "no-store"  # business data is never cached
        if request.headers.get("x-forwarded-proto") == "https" or request.url.scheme == "https":
            response.headers["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"
        return response

    app.include_router(create_workshop_router(get_conn, ip_of=client_ip))
    app.add_middleware(BodyLimit, max_bytes=MAX_BODY)

    @app.exception_handler(RequestValidationError)
    async def invalid_request(request: Request, exc: RequestValidationError):
        # Say which field is wrong, but never echo the submitted value back (found by testing: echoing a NaN
        # crashed the error page; echoing input is also a needless data leak).
        errors = [{"loc": [str(x) for x in e.get("loc", ())], "msg": str(e.get("msg", "invalid")), "type": str(e.get("type", ""))}
                  for e in exc.errors()]
        return JSONResponse({"detail": errors}, status_code=422, headers={"Cache-Control": "no-store"})

    @app.exception_handler(sqlite3.OperationalError)
    async def db_busy(request: Request, exc: sqlite3.OperationalError):
        # Very heavy load: answer "try again" rather than a crash page.
        return JSONResponse({"detail": "server busy, please try again"}, status_code=503,
                            headers={**SECURITY_HEADERS, "Retry-After": "2", "Cache-Control": "no-store"})

    @app.api_route("/healthz", methods=["GET", "HEAD"])
    def healthz() -> dict:
        conn = get_conn()
        try:
            conn.execute("SELECT 1").fetchone()
            return {"status": "ok"}
        finally:
            conn.close()

    if STATIC_DIR and Path(STATIC_DIR).is_dir():
        static = Path(STATIC_DIR)
        app.mount("/assets", StaticFiles(directory=static / "assets"), name="assets")
        if (static / "workshop").is_dir():
            app.mount("/workshop", StaticFiles(directory=static / "workshop"), name="workshop-icons")

        @app.get("/", include_in_schema=False)
        def root() -> RedirectResponse:
            return RedirectResponse("/workshop.html")

        @app.api_route("/workshop.html", methods=["GET", "HEAD"], include_in_schema=False)
        def page() -> FileResponse:
            return FileResponse(static / "workshop.html", headers={"Cache-Control": "no-cache"})

    return app


app = create_app()
