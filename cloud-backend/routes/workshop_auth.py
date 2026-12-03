"""Login and sessions for Accord Workshop.

Security design (keep it this way):
  * Passwords are hashed with PBKDF2-HMAC-SHA256, 310,000 rounds, random 16-byte salt. Never stored plain.
  * A login gives a random 256-bit session token. Only its SHA-256 hash is stored, so a stolen
    database cannot be used to log in. Sessions expire (7 days) and are deleted on logout.
  * The token is sent as an HttpOnly + SameSite=Strict cookie (JavaScript can't read it, other
    sites can't send it). An "Authorization: Bearer <token>" header also works (for tests/tools).
  * 5 wrong passwords in a row lock that account for 15 minutes.
  * The business_id ALWAYS comes from the logged-in user, never from the request, so one
    business can never read another business's data.
  * The very first owner account can only be created with WORKSHOP_SETUP_CODE (env variable).
    If that variable is not set, setup over the API is switched off.
"""
from __future__ import annotations

import hashlib
import hmac
import os
import secrets
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Annotated, Callable, Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Request, Response
from pydantic import BaseModel, Field, model_validator

COOKIE_NAME = "fw_session"
SESSION_DAYS = 7
MAX_FAILED = 5            # wrong passwords from ONE address before that address is locked out of that account
MAX_FAILED_GLOBAL = 50    # wrong passwords from ALL addresses before the account locks for everyone (botnet guessing)
LOCK_MINUTES = 15
# Very common passwords people pick. Refused for new logins and password changes.
COMMON_PASSWORDS = {
    "1234567890", "12345678910", "123456789a", "a123456789", "1111111111", "0000000000", "password123", "password1234",
    "password@123", "qwertyuiop", "qwerty1234", "qwerty12345", "asdfghjkl1", "abcdefghij", "abcd123456", "abc1234567",
    "iloveyou123", "welcome123", "welcome@123", "admin12345", "admin@1234", "india12345", "india@1234", "1q2w3e4r5t",
    "zaq12wsxcde", "letmein1234", "sunshine123", "changeme123", "workshop123", "furniture123", "accord1234",
}
PBKDF2_ROUNDS = 310_000

AUTH_SCHEMA = """
CREATE TABLE IF NOT EXISTS fw_users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    business_id TEXT NOT NULL,
    username TEXT NOT NULL UNIQUE,
    display_name TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'staff',
    active INTEGER NOT NULL DEFAULT 1,
    failed_attempts INTEGER NOT NULL DEFAULT 0,
    locked_until TEXT,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS fw_login_failures (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT NOT NULL,
    ip TEXT NOT NULL,
    at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fw_login_failures ON fw_login_failures(username, at);
CREATE TABLE IF NOT EXISTS fw_sessions (
    token_hash TEXT PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES fw_users(id),
    business_id TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"""


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def hash_password(password: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, PBKDF2_ROUNDS)
    return f"pbkdf2_sha256${PBKDF2_ROUNDS}${salt.hex()}${digest.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        algo, rounds, salt_hex, hash_hex = stored.split("$")
        if algo != "pbkdf2_sha256":
            return False
        digest = hashlib.pbkdf2_hmac("sha256", password.encode(), bytes.fromhex(salt_hex), int(rounds))
        return hmac.compare_digest(digest.hex(), hash_hex)
    except (ValueError, TypeError):
        return False


# Checked against when the username doesn't exist, so a wrong username takes exactly as long as a wrong password
# (found by testing: unknown usernames took ~1.85x longer, which revealed which usernames are real).
_DUMMY_HASH = hash_password("not-a-real-password-just-for-timing")


def password_problem(password: str, username: str = "") -> str | None:
    p = password.lower()
    if len(password) < 10:
        return "password must be at least 10 characters"
    if p in COMMON_PASSWORDS or len(set(p)) <= 2:
        return "password is too common, choose another"
    if username and len(username) >= 3 and username.lower() in p:
        return "password must not contain the username"
    return None


def _token_hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


@dataclass
class CurrentUser:
    id: int
    business_id: str
    username: str
    display_name: str
    role: str


class LoginIn(BaseModel):
    username: str = Field(min_length=3, max_length=40)
    password: str = Field(min_length=1, max_length=200)


class _PasswordRules(BaseModel):
    @model_validator(mode="after")
    def _strong_enough(self):
        problem = password_problem(getattr(self, "password", ""), getattr(self, "username", ""))
        if problem:
            raise ValueError(problem)
        return self


class SetupIn(_PasswordRules):
    setup_code: str = Field(min_length=1, max_length=200)
    business_id: str = Field(min_length=1, max_length=64, pattern=r"^[a-z0-9-]+$")
    username: str = Field(min_length=3, max_length=40, pattern=r"^[a-z0-9_.]+$")
    display_name: str = Field(min_length=1, max_length=80)
    password: str = Field(min_length=10, max_length=200)


class PasswordIn(BaseModel):
    current_password: str = Field(min_length=1, max_length=200)
    new_password: str = Field(min_length=10, max_length=200)


class UserUpdateIn(BaseModel):
    active: bool


class NewUserIn(_PasswordRules):
    username: str = Field(min_length=3, max_length=40, pattern=r"^[a-z0-9_.]+$")
    display_name: str = Field(min_length=1, max_length=80)
    password: str = Field(min_length=10, max_length=200)
    role: Literal["owner", "staff"] = "staff"


def build_auth(get_conn: Callable[[], sqlite3.Connection], ensure_schema: Callable[[sqlite3.Connection], None],
               ip_of: Callable[[Request], str] | None = None):
    """Returns (router, current_user dependency, owner_only dependency).
    ip_of(request) gives the caller's address (the server passes a proxy-aware version)."""
    router = APIRouter(prefix="/api/v1/workshop/auth", tags=["workshop-auth"])
    ip_of = ip_of or (lambda r: r.client.host if r.client else "unknown")

    def locked(conn, username: str, ip: str) -> bool:
        since = (_utcnow() - timedelta(minutes=LOCK_MINUTES)).isoformat()
        here = conn.execute("SELECT COUNT(*) FROM fw_login_failures WHERE username = ? AND ip = ? AND at > ?", (username, ip, since)).fetchone()[0]
        if here >= MAX_FAILED:
            return True
        return conn.execute("SELECT COUNT(*) FROM fw_login_failures WHERE username = ? AND at > ?", (username, since)).fetchone()[0] >= MAX_FAILED_GLOBAL

    def record_failure(conn, username: str, ip: str) -> None:
        now = _utcnow()
        conn.execute("INSERT INTO fw_login_failures (username, ip, at) VALUES (?, ?, ?)", (username, ip, now.isoformat()))
        conn.execute("DELETE FROM fw_login_failures WHERE at < ?", ((now - timedelta(days=1)).isoformat(),))

    def conn_ready() -> sqlite3.Connection:
        conn = get_conn()
        ensure_schema(conn)
        return conn

    def create_user(conn, business_id, username, display_name, password, role) -> int:
        if conn.execute("SELECT 1 FROM fw_users WHERE username = ?", (username,)).fetchone():
            raise HTTPException(status_code=409, detail="username already taken")
        cur = conn.execute(
            "INSERT INTO fw_users (business_id, username, display_name, password_hash, role, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            (business_id, username, display_name, hash_password(password), role, _utcnow().isoformat()),
        )
        return cur.lastrowid

    def set_cookie(request: Request, response: Response, token: str) -> None:
        secure = request.url.scheme == "https" or os.getenv("WORKSHOP_COOKIE_SECURE", "") == "1"
        response.set_cookie(
            COOKIE_NAME, token, max_age=SESSION_DAYS * 86400, httponly=True,
            samesite="strict", secure=secure, path="/api/v1/workshop",
        )

    def current_user(request: Request) -> CurrentUser:
        user = lookup_user(request)
        if user is None:
            raise HTTPException(status_code=401, detail="login required")
        return user

    def lookup_user(request: Request) -> CurrentUser | None:
        token = request.cookies.get(COOKIE_NAME)
        auth = request.headers.get("authorization", "")
        if not token and auth.lower().startswith("bearer "):
            token = auth[7:].strip()
        if not token:
            return None
        conn = conn_ready()
        try:
            row = conn.execute(
                """SELECT u.id, u.business_id, u.username, u.display_name, u.role, u.active, s.expires_at
                   FROM fw_sessions s JOIN fw_users u ON u.id = s.user_id WHERE s.token_hash = ?""",
                (_token_hash(token),),
            ).fetchone()
            if row is None or not row["active"] or row["expires_at"] < _utcnow().isoformat():
                return None
            return CurrentUser(row["id"], row["business_id"], row["username"], row["display_name"], row["role"])
        finally:
            conn.close()

    def owner_only(user: CurrentUser = Depends(current_user)) -> CurrentUser:
        if user.role != "owner":
            raise HTTPException(status_code=403, detail="only the owner can do this")
        return user

    @router.post("/setup", status_code=201)
    def setup(payload: SetupIn) -> dict:
        expected = os.getenv("WORKSHOP_SETUP_CODE", "")
        if not expected:
            raise HTTPException(status_code=403, detail="setup is switched off")
        if not hmac.compare_digest(payload.setup_code.encode("utf-8"), expected.encode("utf-8")):
            raise HTTPException(status_code=403, detail="wrong setup code")
        conn = conn_ready()
        try:
            conn.execute("BEGIN IMMEDIATE")
            if conn.execute("SELECT 1 FROM fw_users WHERE business_id = ?", (payload.business_id,)).fetchone():
                raise HTTPException(status_code=409, detail="this business already has an owner")
            create_user(conn, payload.business_id, payload.username, payload.display_name, payload.password, "owner")
            conn.commit()
            return {"status": "ok"}
        finally:
            conn.close()

    @router.post("/login")
    def login(payload: LoginIn, request: Request, response: Response) -> dict:
        username = payload.username.strip().lower()
        ip = ip_of(request)
        conn = conn_ready()
        try:
            conn.execute("BEGIN IMMEDIATE")
            if locked(conn, username, ip):
                raise HTTPException(status_code=429, detail="too many wrong tries, try again in 15 minutes")
            row = conn.execute("SELECT * FROM fw_users WHERE username = ?", (username,)).fetchone()
            ok = verify_password(payload.password, row["password_hash"] if row is not None else _DUMMY_HASH)
            if row is None or not row["active"] or not ok:
                record_failure(conn, username, ip)
                conn.commit()
                raise HTTPException(status_code=401, detail="wrong username or password")
            now = _utcnow()
            token = secrets.token_urlsafe(32)
            conn.execute("DELETE FROM fw_login_failures WHERE username = ? AND ip = ?", (username, ip))
            conn.execute("DELETE FROM fw_sessions WHERE expires_at < ?", (now.isoformat(),))
            conn.execute(
                "INSERT INTO fw_sessions (token_hash, user_id, business_id, expires_at, created_at) VALUES (?, ?, ?, ?, ?)",
                (_token_hash(token), row["id"], row["business_id"], (now + timedelta(days=SESSION_DAYS)).isoformat(), now.isoformat()),
            )
            conn.commit()
            set_cookie(request, response, token)
            return {"status": "ok", "token": token,
                    "user": {"username": row["username"], "display_name": row["display_name"], "role": row["role"]}}
        finally:
            conn.close()

    @router.post("/logout")
    def logout(request: Request, response: Response) -> dict:
        token = request.cookies.get(COOKIE_NAME)
        if token:
            conn = conn_ready()
            try:
                conn.execute("DELETE FROM fw_sessions WHERE token_hash = ?", (_token_hash(token),))
                conn.commit()
            finally:
                conn.close()
        response.delete_cookie(COOKIE_NAME, path="/api/v1/workshop")
        return {"status": "ok"}

    @router.get("/session")
    def session(request: Request) -> dict:
        """Used when the app opens: tells who is logged in, or user=null. Never an error."""
        user = lookup_user(request)
        if user is None:
            return {"status": "ok", "user": None}
        return {"status": "ok", "user": {"username": user.username, "display_name": user.display_name, "role": user.role}}

    @router.get("/me")
    def me(user: CurrentUser = Depends(current_user)) -> dict:
        return {"status": "ok", "user": {"username": user.username, "display_name": user.display_name, "role": user.role}}

    @router.post("/users", status_code=201)
    def add_user(payload: NewUserIn, user: CurrentUser = Depends(owner_only)) -> dict:
        conn = conn_ready()
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                create_user(conn, user.business_id, payload.username, payload.display_name, payload.password, payload.role)
            except sqlite3.IntegrityError as exc:
                raise HTTPException(status_code=409, detail="username already taken") from exc
            conn.commit()
            return {"status": "ok"}
        finally:
            conn.close()

    @router.post("/password")
    def change_password(payload: PasswordIn, request: Request, user: CurrentUser = Depends(current_user)) -> dict:
        conn = conn_ready()
        try:
            conn.execute("BEGIN IMMEDIATE")
            ip = ip_of(request)
            if locked(conn, user.username, ip):
                raise HTTPException(status_code=429, detail="too many wrong tries, try again in 15 minutes")
            row = conn.execute("SELECT password_hash FROM fw_users WHERE id = ?", (user.id,)).fetchone()
            if not verify_password(payload.current_password, row["password_hash"]):
                # Found by testing: with a stolen session, the current password could be guessed here without limit.
                record_failure(conn, user.username, ip)
                conn.commit()
                raise HTTPException(status_code=403, detail="current password is wrong")
            if payload.new_password == payload.current_password:
                raise HTTPException(status_code=422, detail="new password must be different")
            problem = password_problem(payload.new_password, user.username)
            if problem:
                raise HTTPException(status_code=422, detail=problem)
            conn.execute("UPDATE fw_users SET password_hash = ? WHERE id = ?", (hash_password(payload.new_password), user.id))
            # Log out every other phone/tablet that was using the old password.
            token = request.cookies.get(COOKIE_NAME) or ""
            conn.execute("DELETE FROM fw_sessions WHERE user_id = ? AND token_hash != ?", (user.id, _token_hash(token)))
            conn.commit()
            return {"status": "ok"}
        finally:
            conn.close()

    @router.get("/users")
    def list_users(user: CurrentUser = Depends(owner_only)) -> dict:
        conn = conn_ready()
        try:
            rows = conn.execute(
                "SELECT id, username, display_name, role, active FROM fw_users WHERE business_id = ? ORDER BY role, username",
                (user.business_id,)).fetchall()
            return {"status": "ok", "items": [{**dict(r), "active": bool(r["active"]), "is_me": r["id"] == user.id} for r in rows]}
        finally:
            conn.close()

    @router.patch("/users/{user_id}")
    def update_user(user_id: Annotated[int, Path(ge=1, le=2**53)], payload: UserUpdateIn, user: CurrentUser = Depends(owner_only)) -> dict:
        if user_id == user.id:
            raise HTTPException(status_code=422, detail="you cannot switch off your own account")
        conn = conn_ready()
        try:
            conn.execute("BEGIN IMMEDIATE")
            if conn.execute("SELECT 1 FROM fw_users WHERE id = ? AND business_id = ?", (user_id, user.business_id)).fetchone() is None:
                raise HTTPException(status_code=404, detail="user not found")
            conn.execute("UPDATE fw_users SET active = ? WHERE id = ?", (1 if payload.active else 0, user_id))
            if not payload.active:
                conn.execute("DELETE FROM fw_sessions WHERE user_id = ?", (user_id,))  # logged out at once
            conn.commit()
            return {"status": "ok"}
        finally:
            conn.close()

    return router, current_user, owner_only


def create_owner_cli() -> None:
    """Create the first owner from the terminal (safer than the API):
    cd cloud-backend && python -m routes.workshop_auth"""
    import getpass

    if os.getenv("WORKSHOP_DB_PATH"):
        from workshop_server import get_conn  # slim server (free hosting)
    else:
        from main import get_conn  # noqa: WPS433  old full app
    from routes.workshop_routes import ensure_workshop_schema

    business_id = input("Business id (lowercase, e.g. sharma-furniture): ").strip().lower()
    username = input("Owner username (lowercase): ").strip().lower()
    display = input("Owner name to show: ").strip()
    password = getpass.getpass("Password (10+ characters): ")
    problem = password_problem(password, username)
    if problem:
        raise SystemExit(f"Not created: {problem}.")
    conn = get_conn()
    ensure_workshop_schema(conn)
    if conn.execute("SELECT 1 FROM fw_users WHERE username = ?", (username,)).fetchone():
        raise SystemExit(f"Not created: the username '{username}' is already taken. Pick another one.")
    conn.execute(
        "INSERT INTO fw_users (business_id, username, display_name, password_hash, role, created_at) VALUES (?, ?, ?, ?, 'owner', ?)",
        (business_id, username, display, hash_password(password), _utcnow().isoformat()),
    )
    conn.commit()
    print("Owner created. You can log in now.")


if __name__ == "__main__":
    create_owner_cli()
