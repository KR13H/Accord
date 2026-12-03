"""Smoke test: run after every deploy/update. Read-only: it never creates or changes business data.

  python3 deploy/workshop/smoke_test.py https://sharma-workshop.duckdns.org owner_username
  (it asks for the password; or set WORKSHOP_SMOKE_PASSWORD)

Checks: server up, page + security headers, HTTPS cookie flags, login, home numbers, lists, weekly report, logout.
Exit code 0 = all good.
"""
import getpass
import json
import os
import sys
import time
import urllib.error
import urllib.request
from http.cookiejar import CookieJar

base = sys.argv[1].rstrip("/") if len(sys.argv) > 1 else "http://127.0.0.1:8000"
user = sys.argv[2] if len(sys.argv) > 2 else input("Username: ")
pw = os.getenv("WORKSHOP_SMOKE_PASSWORD") or getpass.getpass("Password: ")
jar = CookieJar()
opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
results = []


def call(method, path, body=None):
    req = urllib.request.Request(base + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json"} if body is not None else {})
    t = time.perf_counter()
    try:
        r = opener.open(req, timeout=20)
        return r.status, dict(r.headers), r.read(), (time.perf_counter() - t) * 1000
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read(), (time.perf_counter() - t) * 1000


def check(name, ok, detail=""):
    results.append((name, ok, detail))
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}")


s, h, b, ms = call("GET", "/healthz")
check("server is up (/healthz)", s == 200 and json.loads(b) == {"status": "ok"}, f"{ms:.0f} ms")
s, h, b, ms = call("GET", "/workshop.html")
csp = {k.lower(): v for k, v in h.items()}.get("content-security-policy", "")
check("app page loads", s == 200 and b"<div id=\"root\">" in b, f"{ms:.0f} ms")
check("security headers present", "default-src 'self'" in csp)
s, h, b, ms = call("GET", "/api/v1/workshop/summary")
check("data is locked without login", s == 401)
s, h, b, ms = call("POST", "/api/v1/workshop/auth/login", {"username": user, "password": pw})
check("login works", s == 200, f"{ms:.0f} ms")
cookie = {k.lower(): v for k, v in h.items()}.get("set-cookie", "").lower()
if base.startswith("https://"):
    check("login cookie is Secure + HttpOnly + SameSite=Strict", all(x in cookie for x in ["secure", "httponly", "samesite=strict"]))
for path, name in [("/api/v1/workshop/summary", "home screen numbers"), ("/api/v1/workshop/materials", "stock list"),
                   ("/api/v1/workshop/orders?only_due=true", "orders with dues"), ("/api/v1/workshop/workers", "labour list"),
                   ("/api/v1/workshop/reports/weekly", "weekly report")]:
    s, h, b, ms = call("GET", path)
    check(name, s == 200 and json.loads(b).get("status") == "ok", f"{ms:.0f} ms")
s, h, b, ms = call("POST", "/api/v1/workshop/auth/logout", {})
s2, *_ = call("GET", "/api/v1/workshop/summary")
check("logout ends the session", s == 200 and s2 == 401)
failed = [r for r in results if not r[1]]
print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
sys.exit(1 if failed else 0)
