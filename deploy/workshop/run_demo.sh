#!/bin/bash
# Accord Workshop — DEMO on your Mac (for presentations). Real app + made-up demo business.
#   bash deploy/workshop/run_demo.sh
# Gives: a link for this Mac, a link for phones on the same Wi-Fi, and (if cloudflared is installed)
# a public https link anyone can open. Stop with Ctrl+C. Every run starts from a fresh copy of the demo data.
set -e
cd "$(dirname "$0")/../.."
ROOT="$(pwd)"
DEMO_DB="${DEMO_DB:-$ROOT/demo/sharma-demo.db}"
LIVE_DB="/tmp/accord-demo-live.db"
[ -f "$DEMO_DB" ] || { echo "Demo data missing: $DEMO_DB  (build it: cd cloud-backend && python ../deploy/workshop/demo_seed.py)"; exit 1; }
rm -f "$LIVE_DB" "$LIVE_DB-wal" "$LIVE_DB-shm"
cp "$DEMO_DB" "$LIVE_DB"

if [ ! -f friday-insights/dist/workshop.html ]; then
  echo "Building the app (first time only)..."
  (cd friday-insights && npm install --no-audit --no-fund && npm run build)
fi

cd cloud-backend
[ -f ../.venv/bin/activate ] && source ../.venv/bin/activate
python3 -m pip install -q -r requirements-workshop.txt

export WORKSHOP_DB_PATH="$LIVE_DB" WORKSHOP_STATIC_DIR="$ROOT/friday-insights/dist" WORKSHOP_RATE_LOGIN="60/60"
IP="$(ipconfig getifaddr en0 2>/dev/null || ipconfig getifaddr en1 2>/dev/null || echo '<your-mac-ip>')"
echo ""
echo "  On this Mac:          http://localhost:8000"
echo "  Phones on same Wi-Fi: http://$IP:8000   (allow incoming connections if macOS asks)"
echo "  Owner login:   rajesh / Teak-Shelf-Lamp-2026"
echo "  Staff login:   pooja  / Blue-Ledger-Kite-48   (cannot cancel entries or export)"
echo ""
if command -v cloudflared >/dev/null 2>&1; then
  export WORKSHOP_TRUST_PROXY=1
  cloudflared tunnel --no-autoupdate --url http://localhost:8000 > /tmp/accord-cloudflared.log 2>&1 &
  CF=$!
  trap 'kill $CF 2>/dev/null' EXIT
  ( for i in $(seq 1 40); do
      URL=$(grep -o 'https://[a-z0-9-]*\.trycloudflare\.com' /tmp/accord-cloudflared.log | head -1)
      if [ -n "$URL" ]; then echo ""; echo "  PUBLIC LINK (share on screen / QR): $URL/workshop.html"; echo ""; break; fi
      sleep 1
    done ) &
else
  echo "  For a public https link anyone can open: brew install cloudflared, then run this again."
fi
exec uvicorn workshop_server:app --host 0.0.0.0 --port 8000 --ws none --no-server-header
