# Host Accord Workshop for free (step by step)

**Goal:** the owner opens `https://<name>.duckdns.org` on his phone, from anywhere, with HTTPS, and it costs ₹0/month.

**Stack:** Oracle Cloud *Always Free* server in India (Mumbai or Hyderabad) → Docker → Caddy (free automatic HTTPS from Let's Encrypt) → the slim Workshop server (`cloud-backend/workshop_server.py`) with its own SQLite file → nightly backups.

Why this option (checked Dec 2026):
- Oracle has India regions, so the data stays in India (good for the DPDP privacy law).
- The free Arm server limit is now **2 CPUs / 12 GB RAM** (reduced from 4/24 on 18 Aug 2026). The Workshop server needs about 100 MB, so that's more than enough.
- **Two catches:**
  1. Oracle **reclaims idle Always Free servers** from Always Free-only accounts. Fix: upgrade the account to *Pay As You Go* (still ₹0 if you only use Always Free resources) and set a budget alert.
  2. People have had free servers disabled when limits changed. Fix: nightly backups **plus a weekly copy off the server** (step 9). Never keep the only copy on a free server.
- Not recommended: free tiers of Render/Koyeb-style hosting (no permanent disk, so the database gets wiped), and Cloudflare *Quick* Tunnels (testing only, no uptime guarantee).

---

## 0. Try it on your Mac first (5 minutes)
```bash
cd ~/Developer/Accord/friday-insights && npm install && npm run build
cd ../cloud-backend && source ../.venv/bin/activate && pip install -r requirements-workshop.txt
export WORKSHOP_DB_PATH=$PWD/workshop.db WORKSHOP_STATIC_DIR=$PWD/../friday-insights/dist
python -m routes.workshop_auth          # create the owner login
uvicorn workshop_server:app --port 8000 --ws none
```
Open http://localhost:8000. This is exactly what the server will run.

## 1. Oracle Cloud account
1. Sign up at oracle.com/cloud/free. It asks for a card to verify you. Always Free resources aren't charged.
2. **Home region: choose `India South (Hyderabad)` or `India West (Mumbai)`.** Pick carefully: you can't change it later, and free servers live in the home region.
3. After the account is active: Billing → **Upgrade to Pay As You Go** (stops idle reclaim). Then Billing → **Budgets → create a budget of US$1 with an email alert**, so you'd know at once if anything ever costs money.
4. Only ever create resources marked **"Always Free-eligible"**.

## 2. Create the server
Compute → Instances → Create:
- Image: **Ubuntu 24.04**
- Shape: **VM.Standard.A1.Flex, 1 OCPU, 6 GB** (Always Free-eligible). If Arm capacity isn't available, **VM.Standard.E2.1.Micro** (AMD, 1 GB) also works.
- Networking: public subnet, **assign a public IPv4 address**.
- SSH keys: upload your Mac's public key (`cat ~/.ssh/id_ed25519.pub`; create one with `ssh-keygen -t ed25519` if you don't have one).
- Boot volume: default size (well inside the free 200 GB).

Write down the **public IP**.

## 3. Free web address (DuckDNS)
1. Go to duckdns.org and sign in.
2. Create a subdomain, e.g. `sharma-workshop` → `sharma-workshop.duckdns.org`.
3. Set its IP to the server's public IP.

## 4. Open only ports 80 and 443
- Oracle console: Networking → your VCN → Security List → **Add Ingress Rules**: source `0.0.0.0/0`, TCP, ports `80` and `443`. Keep `22` (SSH). **Don't open 8000.**
- Oracle's Ubuntu image also blocks ports inside the server. SSH in (`ssh ubuntu@<IP>`) and run:
```bash
sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 80 -j ACCEPT
sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 443 -j ACCEPT
sudo netfilter-persistent save
```

## 5. Install Docker and get the code
```bash
sudo apt update && sudo apt -y upgrade && sudo apt -y install git unattended-upgrades
curl -fsSL https://get.docker.com | sudo sh          # Docker's official installer
sudo usermod -aG docker ubuntu && exit               # log out and back in so the group applies
```
The repo is private, so use a **read-only deploy key**:
```bash
ssh-keygen -t ed25519 -f ~/.ssh/accord_deploy -N ""
cat ~/.ssh/accord_deploy.pub     # GitHub → repo → Settings → Deploy keys → Add (leave "write" OFF)
cat >> ~/.ssh/config <<'CFG'
Host github.com
  IdentityFile ~/.ssh/accord_deploy
CFG
git clone git@github.com:KR13H/Accord.git && cd Accord && git checkout furniture-mvp
```

## 6. Start it
```bash
cp deploy/workshop/.env.example deploy/workshop/.env
nano deploy/workshop/.env              # set DOMAIN=sharma-workshop.duckdns.org
docker compose -f deploy/workshop/docker-compose.yml up -d --build
docker compose -f deploy/workshop/docker-compose.yml exec app python -m routes.workshop_auth   # create the owner login
```
Open `https://sharma-workshop.duckdns.org`. Caddy gets the HTTPS certificate on the first visit; that can take up to a minute.

## 7. Install on the phones
- **iPhone (Safari):** open the address → Share → **Add to Home Screen**.
- **Galaxy Tab (Chrome / Samsung Internet):** menu → **Add to Home screen / Install app**.

## 8. Staff logins
Log in as owner → **Settings** → add a staff account for the office worker. Each person gets their own login. Never share the owner password.

## 9. Backups (do not skip)
Nightly on the server (`crontab -e`, add one line; server time is UTC, so 20:30 UTC = 2:00 AM India):
```
30 20 * * * cd ~/Accord && docker compose -f deploy/workshop/docker-compose.yml exec -T app python backup.py >> ~/backup.log 2>&1
```
This keeps the last 30 daily copies inside the data volume. **Weekly, copy the newest one off the server** (from your Mac):
```bash
ssh ubuntu@<IP> 'cd ~/Accord && docker compose -f deploy/workshop/docker-compose.yml exec -T app sh -c "ls -t /data/backups/*.gz | head -1 | xargs cat"' > ~/Accord-backups/workshop-$(date +%F).db.gz
```
**Restore test, once a month:** `gunzip` a copy and open it with `sqlite3 file.db "select count(*) from fw_payments;"`. A backup you've never restored isn't a backup.

## 10. Updating the app
```bash
cd ~/Accord && git pull && docker compose -f deploy/workshop/docker-compose.yml up -d --build
```
Database changes migrate automatically. Take a backup first (`... exec -T app python backup.py`).

## 11. Security checklist
- [ ] SSH with keys only (Oracle's default). Never enable password login.
- [ ] Only ports 22, 80, 443 open.
- [ ] `unattended-upgrades` installed (automatic security updates).
- [ ] `.env` is never committed. `WORKSHOP_SETUP_CODE` stays empty.
- [ ] Owner password 10+ characters, not used anywhere else.
- [ ] Weekly off-server backup copy is happening.
- [ ] US$1 budget alert set in Oracle.

## Other free options (if Oracle doesn't work out)
| Option | Free? | Catch |
|---|---|---|
| Old PC/laptop at the workshop + Cloudflare Tunnel | Yes (needs a domain on Cloudflare, about ₹100–900/year) | PC must stay on with internet; power cuts = app offline |
| Google Cloud free e2-micro | Yes | US regions only (data leaves India), 1 GB RAM |
| Paid VPS in India | About US$4–6/month | Most reliable; same Docker steps work unchanged |
