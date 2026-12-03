"""Safe copy of the live database (works while the app is running), gzip, keep the last 30.
Run inside the app container:  python backup.py   (the cron line in DEPLOY-FREE.md does this nightly)."""
import gzip
import os
import shutil
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

db = os.getenv("WORKSHOP_DB_PATH", "/data/workshop.db")
out_dir = Path(os.getenv("WORKSHOP_BACKUP_DIR", "/data/backups"))
keep = int(os.getenv("WORKSHOP_BACKUP_KEEP", "30"))
out_dir.mkdir(parents=True, exist_ok=True)
os.chmod(out_dir, 0o700)

stamp = datetime.now(timezone(timedelta(hours=5, minutes=30))).strftime("%Y%m%d-%H%M")
tmp = out_dir / f".tmp-{stamp}.db"
src = sqlite3.connect(db)
dst = sqlite3.connect(tmp)
with dst:
    src.backup(dst)  # consistent snapshot, even during writes
src.close()
dst.close()
if sqlite3.connect(tmp).execute("PRAGMA integrity_check").fetchone()[0] != "ok":
    raise SystemExit("backup failed integrity check")
final = out_dir / f"workshop-{stamp}.db.gz"
with open(tmp, "rb") as f_in, gzip.open(final, "wb") as f_out:
    shutil.copyfileobj(f_in, f_out)
tmp.unlink()
os.chmod(final, 0o600)
for old in sorted(out_dir.glob("workshop-*.db.gz"))[:-keep]:
    old.unlink()
print(f"backup ok: {final.name}")
