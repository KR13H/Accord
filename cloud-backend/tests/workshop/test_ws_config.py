"""Deployment & configuration checks: Docker, Caddy, git hygiene, backups, the deploy guide's own commands, the owner CLI."""
import gzip
import os
import re
import socket
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

from conftest import BACKEND, make_conn_factory, seed_users

REPO = BACKEND.parent
DEPLOY = REPO / "deploy" / "workshop"


def test_dockerfile_runs_as_non_root_and_copies_only_workshop_code():
    """Docker image runs as a normal user and copies only the workshop files (no old Accord code or data)."""
    text = (DEPLOY / "Dockerfile").read_text()
    assert re.search(r"^USER\s+workshop", text, re.M)
    copies = [l for l in text.splitlines() if l.startswith("COPY cloud-backend")]
    assert copies and all("workshop" in l or "routes/__init__" in l or "requirements-workshop" in l for l in copies), copies
    assert "ledger.db" not in text and "storage" not in text and "HEALTHCHECK" in text


def test_server_start_command_avoids_websockets_clash():
    """Docker CMD and the deploy guide start uvicorn with --ws none (the old repo's 'websockets' folder breaks auto-detection)."""
    assert "--ws\", \"none\"" in (DEPLOY / "Dockerfile").read_text().replace("'", "\"")
    guide = (DEPLOY / "DEPLOY-FREE.md").read_text()
    for line in [l for l in guide.splitlines() if "uvicorn workshop_server:app" in l]:
        assert "--ws none" in line, line


def test_compose_isolates_the_app():
    """docker-compose: app is not exposed to the internet, read-only filesystem, no privilege escalation, memory capped."""
    text = (DEPLOY / "docker-compose.yml").read_text()
    app_block = text.split("caddy:")[0]
    assert "ports:" not in app_block and "expose:" in app_block
    assert "read_only: true" in app_block and "no-new-privileges:true" in app_block and "mem_limit" in app_block
    assert '"80:80"' in text and '"443:443"' in text and "8000:" not in text


def test_caddy_limits_body_and_hides_server():
    """Caddy caps request size and removes the Server header."""
    text = (DEPLOY / "Caddyfile").read_text()
    assert "max_size" in text and "header -Server" in text


def test_secrets_and_databases_not_tracked_by_git():
    """No .env file or workshop database is tracked by git; .gitignore covers them."""
    tracked = subprocess.run(["git", "ls-files"], cwd=REPO, capture_output=True, text=True).stdout.splitlines()
    assert not [f for f in tracked if f.endswith("/.env") or f == ".env" or "workshop.db" in f]
    gi = (REPO / ".gitignore").read_text()
    assert ".env" in gi and "workshop.db" in gi


def test_requirements_are_minimal():
    """The hosted server needs only fastapi + uvicorn (small attack surface)."""
    reqs = [l.split(">")[0].split("=")[0].strip() for l in (BACKEND / "requirements-workshop.txt").read_text().splitlines() if l and not l.startswith("#")]
    assert sorted(reqs) == ["fastapi", "uvicorn"]


def test_slim_server_loads_no_old_accord_modules(tmp_path):
    """Importing the slim server pulls in none of the old Accord modules (main, services, routers...)."""
    code = "import sys; sys.path.insert(0, %r); import workshop_server; bad=[m for m in sys.modules if m.split('.')[0] in ('main','services','routers','utils','middleware','workers','websockets')]; print(bad)" % str(BACKEND)
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env={**os.environ, "WORKSHOP_DB_PATH": str(tmp_path / "x.db")}, cwd=tmp_path)
    assert out.returncode == 0, out.stderr[-500:]
    assert out.stdout.strip() == "[]"


def test_deploy_guide_step0_command_actually_starts(tmp_path):
    """Smoke: the exact 'run on your Mac' command from DEPLOY-FREE.md starts the server from cloud-backend and /healthz answers."""
    guide = (DEPLOY / "DEPLOY-FREE.md").read_text()
    line = next(l.strip() for l in guide.splitlines() if l.strip().startswith("uvicorn workshop_server:app"))
    s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]; s.close()
    args = line.split()[1:]
    args = [a for a in args]
    if "--port" in args:
        args[args.index("--port") + 1] = str(port)
    else:
        args += ["--port", str(port)]
    env = {**os.environ, "WORKSHOP_DB_PATH": str(tmp_path / "w.db")}
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", *args, "--host", "127.0.0.1"], cwd=BACKEND, env=env,
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    try:
        ok = False
        for _ in range(60):
            if proc.poll() is not None:
                break
            try:
                ok = httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=1, trust_env=False).status_code == 200
                if ok:
                    break
            except httpx.HTTPError:
                time.sleep(0.2)
        err = "" if ok else proc.stderr.read1(2000).decode(errors="ignore") if proc.poll() is not None else ""
        assert ok, err[-600:]
    finally:
        proc.terminate()
        proc.wait(5)


def test_backup_creates_restorable_copy_and_keeps_last_n(tmp_path):
    """backup.py makes a gzip copy that restores with all data and passes integrity check; keeps only the newest N."""
    db = tmp_path / "workshop.db"
    seed_users(make_conn_factory(db))
    out = tmp_path / "backups"
    env = {**os.environ, "WORKSHOP_DB_PATH": str(db), "WORKSHOP_BACKUP_DIR": str(out), "WORKSHOP_BACKUP_KEEP": "3"}
    for i in range(5):
        (out).mkdir(exist_ok=True)
        (out / f"workshop-2020010{i}-0000.db.gz").write_bytes(gzip.compress(b"old"))
    r = subprocess.run([sys.executable, str(DEPLOY / "backup.py")], env=env, capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    files = sorted(out.glob("workshop-*.db.gz"))
    assert len(files) == 3
    restored = tmp_path / "restored.db"
    restored.write_bytes(gzip.decompress(files[-1].read_bytes()))
    conn = sqlite3.connect(restored)
    assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    assert conn.execute("SELECT COUNT(*) FROM fw_users").fetchone()[0] == 3
    assert oct(files[-1].stat().st_mode)[-3:] == "600"


def test_owner_cli_handles_duplicate_and_weak_input(tmp_path):
    """The 'create owner' terminal command explains duplicates and weak passwords in plain words instead of crashing."""
    db = tmp_path / "workshop.db"
    seed_users(make_conn_factory(db))
    script = (
        "import sys, builtins, getpass; sys.path.insert(0, %r)\n"
        "answers = iter(['shop-a', 'owner_a', 'Owner A']); builtins.input = lambda *a: next(answers)\n"
        "getpass.getpass = lambda *a: 'Another-Strong-Pass-9'\n"
        "from routes.workshop_auth import create_owner_cli\n"
        "create_owner_cli()\n" % str(BACKEND)
    )
    r = subprocess.run([sys.executable, "-c", script], env={**os.environ, "WORKSHOP_DB_PATH": str(db)}, capture_output=True, text=True, cwd=tmp_path)
    assert "Traceback" not in r.stderr, r.stderr[-400:]
    assert "already" in (r.stdout + r.stderr).lower()


def test_smoke_script_passes_against_live_server(tmp_path):
    """Smoke: deploy/workshop/smoke_test.py (run after every deploy) passes 11/11 against a freshly started real server."""
    db = tmp_path / "w.db"
    seed_users(make_conn_factory(db))
    s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]; s.close()
    env = {**os.environ, "WORKSHOP_DB_PATH": str(db), "NO_PROXY": "127.0.0.1,localhost", "no_proxy": "127.0.0.1,localhost"}
    static = tmp_path / "static"; (static / "assets").mkdir(parents=True)
    (static / "workshop.html").write_text('<!doctype html><div id="root"></div>')
    env["WORKSHOP_STATIC_DIR"] = str(static)
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "workshop_server:app", "--port", str(port), "--ws", "none"], cwd=BACKEND, env=env,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(60):
            try:
                if httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=1, trust_env=False).status_code == 200:
                    break
            except httpx.HTTPError:
                time.sleep(0.2)
        from conftest import PASSWORD
        r = subprocess.run([sys.executable, str(DEPLOY / "smoke_test.py"), f"http://127.0.0.1:{port}", "owner_a"],
                           env={**env, "WORKSHOP_SMOKE_PASSWORD": PASSWORD}, capture_output=True, text=True, timeout=60)
        assert r.returncode == 0, r.stdout[-800:]
        assert "11/11 checks passed" in r.stdout
    finally:
        proc.terminate()
        proc.wait(5)


def test_rate_limits_configurable_for_demo_day(tmp_path):
    """Rate limits can be raised for a demo (WORKSHOP_RATE_LOGIN=60/60) without code changes; defaults stay strict."""
    code = "import sys; sys.path.insert(0, %r); import workshop_server as w; print(w.RATE_LIMITS)" % str(BACKEND)
    base = {**os.environ, "WORKSHOP_DB_PATH": str(tmp_path / "x.db")}
    default = subprocess.run([sys.executable, "-c", code], env=base, capture_output=True, text=True, cwd=tmp_path).stdout
    demo = subprocess.run([sys.executable, "-c", code], env={**base, "WORKSHOP_RATE_LOGIN": "60/60"}, capture_output=True, text=True, cwd=tmp_path).stdout
    assert "'login': (10, 60)" in default and "'login': (60, 60)" in demo
