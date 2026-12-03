# Accord Workshop — Project Tracker

> The single source of truth for the furniture-maker version of Accord.
> Update this file every time something is added, fixed, or found broken.
> Last updated: 2026-12-03 (testing round) · Branch: `furniture-mvp`
> **Test report:** `Accord-Workshop-Test-Report.xlsx` (149 tests, 32 bugs found & fixed). **Demo day:** `deploy/workshop/DEMO.md`.

---

## 0. Ground rules

1. **Krish does all git commit/push/pull from his own VS Code.** No AI tool or script pushes.
2. Work on `furniture-mvp`. `main` only gets merged after Krish has run and checked it.
3. **Careful with Copilot.** It has damaged files before. No bulk "fix all" edits. Review every diff.
4. **Privacy first.** Customer/worker names, phones, UPI IDs, amounts and stock stay on our machines and our server. Never paste real data or source code into ChatGPT, Gemini or other outside tools.
5. **Simple and calm.** White/beige, no flashy effects, 4 tabs, big touch targets. If a screen needs explaining, it's too complicated.
6. Every screen text exists in **English and Hindi** (section 7).

---

## 1. What we are building

A simple app a furniture workshop owner opens on his phone or tablet to know where the business stands, and that slowly brings order to an owner-run business (see `docs/research/`).

**First customer:** a profitable furniture maker with no organisation. The owner handles orders, customers and checking the accounts. There is an older traditional accountant and one office worker (salaries, email, some tax). 40–50 workers: in-house carpenters, plus hired electricians, tile/stone fitters and builders (majdoor).

### Phases

| Phase | What | Status |
|---|---|---|
| 1 | Materials stock, customers + orders, payments & dues | **Built** |
| 1b | Login/security, labour + payouts with UPI proof (UTR), 6-number home, weekly report, phone app | **Built tonight — Krish to run & check** |
| 1c | Free hosting package, owner corrections, advances, price-jump check, pay-the-shop, staff logins, password change, accountant export | **Built 2026-12-03 — tested end-to-end in a real browser** |
| 1d | Heavy testing round: unit, integration, security (SAST + DAST + fuzzing), concurrency, 13-week business simulation, performance, E2E, smoke, regression. 32 bugs fixed. Demo kit. | **Done 2026-12-03** |
| 2 | Quotes (estimate → order) | Not started (DB ready: `fw_orders.status='quote'`) |
| 3 | Production stages per order + material used per order | Not started (DB ready: `fw_orders.stage`, `fw_stock_moves.order_id`) |
| 4 | Remaining organisation features: approval above a limit, attendance, thekedar ledger, bill photos | Planned (section 10) |

---

## 2. The phone app (iPhone 13 Pro + Galaxy Tab S7) — cheapest way

**Choice: an installable web app (PWA).** One code base, works on both devices, **costs nothing**, and updates instantly without an app store.
- Native App Store apps need Apple's paid developer membership (about US$99/year) and Play Store has a one-time fee; not needed now. If we ever need a store app, the repo already has Capacitor (`friday-insights/ios`) to wrap the same code.
- **No service worker on purpose.** Nothing is cached offline, so the phone never shows old numbers and no business data sits in the phone's cache. Only the language choice is saved on the phone.

**Install on the phone (after it's hosted, see section 3):**
- **iPhone (Safari):** open `https://<your-domain>/workshop.html` → Share button → **Add to Home Screen**.
- **Galaxy Tab (Chrome or Samsung Internet):** open the same link → menu (⋮ / ≡) → **Add to Home screen / Install app**.
It then opens full-screen like a normal app, with a chair icon.

**Screens (4 tabs, bottom bar):**
1. **Home** – 6 numbers: To collect from customers · Received (7 days) · Paid out (7 days) · In minus out (7 days) · Materials running low · Deliveries due in 7 days (and how many are late). Tap a number to jump to its tab. Button: **Weekly report**.
2. **Stock** – materials, stock in / use / fix count, history, low-stock tag.
3. **Money** – orders, customers, record payment, balance due, recent payments.
4. **Labour** – workers (carpenter, electrician, tile/stone fitter, mason, painter, polish, sofa/cushion, helper/majdoor), **Pay** button with UTR, recent payouts with "Proof logged / No proof" tags.

---

## 3. How to run it

### 3.1 On your Mac (testing)
```bash
# Terminal 1 – backend
cd ~/Developer/Accord/cloud-backend
source ../.venv/bin/activate
python -m routes.workshop_auth        # ONE TIME: creates the owner login (asks business id, username, password 10+ chars)
uvicorn main:app --reload --host 0.0.0.0 --port 8000

# Terminal 2 – frontend
cd ~/Developer/Accord/friday-insights
npm install                           # first time only
npm run dev -- --host
```
- On the Mac: open `http://localhost:5173/workshop.html`.
- On the iPhone/Tab **on the same Wi-Fi**: don't expose the Vite dev server (`--host`) — use the slim server instead (`deploy/workshop/DEPLOY-FREE.md` step 0, or `bash deploy/workshop/run_demo.sh`) and open `http://<Mac's IP>:8000`. Testing only (plain http).

Tests (temporary database, never touches `ledger.db`):
```bash
cd cloud-backend && python -m pytest -q tests/test_workshop_routes.py
```

### 3.2 For real use — FREE hosting (decided: build for it)
**Full step-by-step guide: `deploy/workshop/DEPLOY-FREE.md`.** Summary:
- **Oracle Cloud Always Free** server in **India (Mumbai or Hyderabad)** → data stays in India.
- **Docker** runs the slim server (`cloud-backend/workshop_server.py`) + **Caddy** (free automatic HTTPS) + free **DuckDNS** address.
- Free Arm limit is now 2 CPUs / 12 GB (cut from 4/24 on 18 Aug 2026); the app needs about 100 MB.
- **Catches handled in the guide:** Oracle reclaims *idle* Always Free servers → upgrade the account to Pay-As-You-Go (still ₹0 for free resources) + US$1 budget alert. Free servers can be disabled when limits change → nightly backups (`backup.py`, keeps 30) + **weekly off-server copy**.
- The slim server has **its own database file** (`workshop.db`), so the old `ledger.db` with test data never goes online.
- Not used: Render/Koyeb-style free tiers (no permanent disk → database wiped), Cloudflare Quick Tunnels (testing only).
- Fallbacks if Oracle fails: old PC at the workshop + Cloudflare Tunnel (needs a cheap domain), or a paid India VPS (about US$4–6/month); the same Docker files work unchanged.

---|---|---|
| **A. Small cloud server in India** (Mumbai/Bangalore region) + Caddy for free automatic HTTPS | roughly US$5–6/month | **Recommended.** Data stays in India (good for the DPDP law). Needs daily backup of the database. |
| B. Cloudflare Tunnel from a computer that's always on | free | Only works while that computer is on and online. |
| C. Free hosting tiers (e.g. Render free) | free | **Not recommended**: free tiers usually have no permanent disk, so the SQLite database can be wiped on restart. |

Production checklist: `npm run build` → serve `friday-insights/dist/` and proxy `/api` to the backend **on the same domain** (cookie is SameSite=Strict); set `WORKSHOP_COOKIE_SECURE=1`; leave `WORKSHOP_SETUP_CODE` unset after the owner is created; nightly backup of `ledger.db`.

---

## 4. Security (main concern)

Tested hard on 2026-12-03 (see the workbook, sheets *Security (OWASP)* and *Static Analysis & DAST*): no test, scan or attack got into the
database or across businesses. Added after testing: write transactions + write queue (race conditions), strict input rules (money ≤ ₹100 crore,
2 decimals, no NaN, no future dates, no control characters, no nulls in edits, capped IDs), owner-only order total/status, lockout per account
+ network address (no owner lock-out, botnet still locked), equal-time login, common-password block, change-password lockout, 64 KB body limit,
proxy-safe client address, validation errors never echo input, axios removed from the phone app.

| What | How |
|---|---|
| Login required for everything | Every `/api/v1/workshop/*` endpoint needs a session (tested: 401 without login). |
| Passwords | PBKDF2-SHA256, 310,000 rounds, random salt. Never stored in plain text. Min 10 characters. |
| Sessions | Random 256-bit token. Only its SHA-256 hash is stored. Expires in 7 days. Logout deletes it. |
| Cookie | HttpOnly (page scripts can't read it), SameSite=Strict (other sites can't use it), Secure on HTTPS, limited to `/api/v1/workshop`. |
| Wrong passwords | 5 wrong tries in a row lock the account for 15 minutes. Same response time for unknown usernames. |
| One business can't see another | `business_id` comes only from the login, never from the request. Every lookup checks it (tested). |
| Creating the first owner | Terminal command `python -m routes.workshop_auth` (safest). The API setup route only works if `WORKSHOP_SETUP_CODE` is set. |
| Staff accounts | Only the owner can add users (`POST /auth/users`). Roles: `owner`, `staff`. |
| Workshop app doesn't use the old app's client | Old `src/api/client.js` sends hard-coded admin headers. The workshop app has its own `api.js` that doesn't. |
| No outside calls from the app | No Google Fonts, no analytics, `no-referrer`, `noindex`. |
| Slim server hardening | Strict Content-Security-Policy, X-Frame-Options DENY, nosniff, HSTS on HTTPS, `Cache-Control: no-store` on all data, no public API docs, rate limits (login 10/min/IP, API 240/min/IP), runs as non-root in a read-only container, only Caddy can reach it. |
| Corrections | Nothing is ever deleted. Only the owner can "cancel" a payment/payout, with a reason. It stays visible (crossed out), stops counting, and the weekly report shows how many were cancelled. |
| Accountability | Every payment and payout records **who entered it**. |
| Passwords | Anyone can change their own; it logs out their other devices. Owner can switch staff logins off instantly. |
| Accountant export | Owner only. CSV is protected against spreadsheet formula injection. |

Still open: see section 8 (#1–#3).

---

## 5. Where the code lives

```
Accord/
├── ACCORD-WORKSHOP-TRACKER.md
├── Accord-Workshop-Test-Report.xlsx     ← TEST REPORT (10 sheets)
├── demo/sharma-demo.db                  ← made-up demo business (Sharma Furniture & Interiors)
├── deploy/workshop/                     ← FREE HOSTING: Dockerfile, docker-compose.yml, Caddyfile, backup.py, .env.example, DEPLOY-FREE.md
│                                           + DEMO: run_demo.sh, DEMO.md, demo_seed.py · smoke_test.py (after every deploy)
├── docs/testing/results/                ← baseline + final JSON for every test tool
├── docs/demo-screenshots/               ← phone/tablet screenshots, English + Hindi
├── docs/research/Accord-Organising-Traditional-Business-Research.docx   ← research report (7 pages, 24 sources)
├── cloud-backend/
│   ├── main.py                          ← old 12,770-line entry point; we only added 2 lines
│   ├── routes/workshop_routes.py        ← all workshop API + tables + weekly report
│   ├── routes/workshop_auth.py          ← login, sessions, lockout, passwords, staff, owner-creation command
│   ├── workshop_server.py               ← SLIM standalone server for hosting (own DB, security headers, rate limits, serves the app)
│   ├── requirements-workshop.txt        ← only fastapi + uvicorn
│   └── tests/workshop/                  ← 149 tests: test_ws_unit / api / server / security / fuzz / concurrency / config / simulation
│       ├── conftest.py                  ← shared fixtures + WS_REPORT json hook
│       └── perf/perf_workshop.py        ← performance & load test (run by hand)
└── friday-insights/
    ├── workshop.html                    ← entry page of the phone app
    ├── vite.config.js                   ← builds index.html (old app) AND workshop.html
    ├── public/workshop/                 ← app icons (chair) + manifest.webmanifest
    └── src/
        ├── workshop-main.jsx            ← starts the app
        ├── workshop.css                 ← Tailwind only, beige, no outside fonts
        └── components/Workshop/
            ├── WorkshopApp.jsx          ← shell, login, Home (6 numbers), Weekly report (+ accountant export), bottom tabs
            ├── SettingsView.jsx         ← change password, staff logins (owner), log out
            ├── StockTab.jsx · MoneyTab.jsx · LabourTab.jsx
            ├── api.js                   ← HTTP client (cookie login, error → plain message)
            ├── ui.jsx · styles.js       ← small shared parts and the calm style
            └── workshopStrings.js       ← all English + Hindi text
```
The old Accord web app (`index.html`, `App.jsx`) is **unchanged**.

---

## 6. Database (SQLite, inside `ledger.db`, all tables start with `fw_`)

| Table | Holds |
|---|---|
| `fw_users`, `fw_sessions` | logins and sessions (hashed) |
| `fw_materials`, `fw_stock_moves` | stock and every change (`opening`/`purchase`/`use`/`adjust`), `moved_on` = India date |
| `fw_customers`, `fw_orders`, `fw_payments` | money in; balance due is calculated, never typed |
| `fw_workers`, `fw_payouts` | money out to labour **or directly to a shop** (`worker_id` empty + `payee_name`): purpose, method, **UTR (unique among live entries)**, bill no. + shop, advance taken back, who entered it, cancel info |

Rules: money in **paise** (no rounding errors) · dates in **India time** (IST) so late-night entries land on the right day · tables are created/migrated automatically.

**API** (all under `/api/v1/workshop`, login needed except login/setup/session): `auth/login`, `auth/logout`, `auth/session`, `auth/me`, `auth/setup`, `auth/password`, `auth/users` (GET/POST/PATCH, owner) · `materials` (+ `/{id}/moves`, optional `shop_payment`) · `customers` · `orders` (+ `/{id}/payments`) · `payments` (+ `/{id}/void`, owner) · `workers` · `payouts` (+ `/{id}/void`, owner) · `summary` · `reports/weekly` · `export.csv?month=YYYY-MM` (owner).

**Safety checks:** purchase price ≥15% above last time → warning on screen + listed in the weekly report · advance taken back can't exceed the pending advance (wages only) · paying a shop by UPI needs a UTR · can't use more stock than you have · payment can't exceed balance · total can't drop below paid · no payment on cancelled orders · quotes aren't dues · UPI payout **must** have a 12-digit UTR · same UTR can't be logged twice · same bill no. from the same shop can't be logged twice · inactive workers can't be paid.

**Weekly report (accurate, computed from records only):** money in (by method), money out (by purpose, top 5 workers), in minus out, new orders, biggest dues, late/upcoming deliveries, stock bought/used value, low stock, payouts **without proof**, **price jumps**, **advances not yet taken back**, **number of cancelled entries**, and plain "what to do this week" points. Print / save as PDF from the report screen. (The old SME "weekly" chart in `SmeDashboard.jsx` is separate and unrelated.)

---

## 7. English / Hindi

- All text: `components/Workshop/workshopStrings.js`. **208 keys in English = 208 in Hindi**, and every `{placeholder}` matches (checked 2026-12-03).
- Language button top-right; choice remembered on the phone.
- Money always shows as ₹ with Indian grouping and normal digits (₹1,25,000) in both languages.
- Words chosen for a North Indian workshop: लेना बाकी, मिला / दिया, बाकी रकम, माल आया, इस्तेमाल, गिनती ठीक करें, दिहाड़ी, ठेके पर, बढ़ई, राजमिस्त्री, हेल्पर (मज़दूर), नग, घन फ़ुट.
- **To do:** a native speaker (ideally the owner or office worker) reads every Hindi screen once.

---

## 8. Status board

### ✅ Checked (2026-12-03, full details in the workbook)
- **149/149 automated tests pass** (baseline before fixes: 113/147). Unit 16 · API 29 · server 3 · security 58 · fuzzing 15 · concurrency 7 · deployment 12 · simulation 9.
- **Business simulation:** 13 weeks, 45 workers, 286 weekly checks against an independent shadow ledger: 286/286 exact; 12/12 fraud scenarios handled; repeated with 5 more random businesses (1,430 checks, 0 mismatches).
- **SAST:** Bandit 9 → 0 · pip-audit 0 · npm audit 32 → 4 (build-time only) · secrets: 0 in workshop code.
- **DAST:** Schemathesis 2,806 attack requests / 505 crashes → 2,562 / 0 crashes · Hypothesis fuzzing ~15,000 requests, 0 crashes.
- **Performance (5-year dataset):** workers 608 → 40 ms, report 162 → 98 ms; 60 realistic users p95 0.6 s, 0 errors.
- **E2E (Chrome, iPhone + Galaxy Tab sizes):** 20-step journey passes. **Smoke:** 11/11 against the demo and in the suite.

### ⚠️ Krish to check on his Mac/phone
- [ ] Try the slim server on the Mac (DEPLOY-FREE.md step 0). That's now the main way to run it; the old full `main.py` route still works too.
- [ ] Log in at `/workshop.html`; add 2 materials, 1 customer + order, 1 payment, 1 worker + UPI payout; check Home numbers and Weekly report.
- [ ] Open on iPhone and Galaxy Tab over Wi-Fi; Add to Home Screen; check layout both portrait and landscape.
- [ ] Switch to Hindi and read every screen.

### ❌ Known gaps
1. **Not hosted yet**: follow `deploy/workshop/DEPLOY-FREE.md` (needs Krish's Oracle account + DuckDNS name).
2. Rate limiting is per server process (in memory). Fine for one small server; revisit if we ever run several.
3. Old parts of the repo: `src/api/client.js` hard-codes admin headers; older SME endpoints have **no login**. Don't expose the old app on the internet.
4. ~~`ledger.db` and storage files in git~~ **Fixed 3 Dec:** no longer tracked (still on disk), now in `.gitignore`. They were test data. Old copies remain in git history: rewrite history only if the repo ever goes public. Same day: the Tally agent's signing key moved to `ACCORD_TALLY_HMAC_SECRET`, and the k8s/cutover database passwords moved into the Secret / `DATABASE_URL`.
5. Orders and materials can't be edited on screen yet (API has it). Payments/payouts can be cancelled by the owner.
6. Staff can do everything except cancel, export and manage logins. No "owner must approve above ₹X" step yet.
7. The repo README still describes real estate; old app menu has 20+ unrelated items.
8. Backend error texts not covered by the app's translations show in English.

---

## 9. Change log (newest first)

### 2026-12-03 — Old-app cleanup
- Tally agent signing key from `ACCORD_TALLY_HMAC_SECRET` (refuses to upload without it); k8s DB password in `accord-secrets`; `cutover_postgres.sh` needs `DATABASE_URL`; `ledger.db` + generated `storage/` output untracked and ignored.

### 2026-12-03 — Testing round (1d) + demo kit
- **Tests:** new `tests/workshop/` suite (149 tests) incl. security attacks, Hypothesis fuzzing, real-server concurrency tests, deployment checks, 13-week simulation with shadow ledger; perf script; JSON results hook.
- **32 bugs fixed** (list + proof in the workbook): 2 critical race conditions (overpaid orders, wrong stock), crashes from huge numbers / nulls / year-0 dates / NaN, staff able to lower order totals, future-dated money, ₹0.001 saved as ₹0, payments on quotes, login timing leak, owner lock-out by attacker, spoofed-IP rate-limit bypass, change-password brute force, weak passwords, unicode setup crash, control characters, phone/UPI formats, no body limit, paisa rounding, theft by "fix count" invisible (new report section), server failing to start (`--ws none`), CLI crash, slow screens (indexes), vulnerable axios (removed), dependency updates, f-string SQL, big amounts cut off on phone.
- **Demo kit:** `deploy/workshop/run_demo.sh`, `DEMO.md`, `demo_seed.py`, `demo/sharma-demo.db`, screenshots; `WORKSHOP_RATE_LOGIN/API` overrides.
- **Smoke test:** `deploy/workshop/smoke_test.py`.
- `friday-insights/package-lock.json`: safe minor updates (npm audit fix, package.json unchanged).

### 2026-12-03 — Phase 1c (free hosting + organisation features)
- **Hosting:** `cloud-backend/workshop_server.py` (slim app, own `workshop.db`, security headers, rate limits, health check, serves the built app); `requirements-workshop.txt`; `deploy/workshop/` (Dockerfile, docker-compose with Caddy, Caddyfile, backup.py, .env.example, **DEPLOY-FREE.md**); `.gitignore` entries for workshop databases/backups.
- **Corrections:** owner-only "cancel entry" for payments and payouts (reason required, nothing deleted, excluded from totals, counted in the report).
- **Advances:** pending advance per worker; take part of it back from a wage payment.
- **Price check:** purchase ≥15% above last price → live warning + weekly report.
- **Pay the shop directly** when stock comes in (UPI + UTR or cash + bill), logged as money out to that shop.
- **Logins:** change password (logs out other devices), owner lists/adds/switches off staff, `auth/session` for the opening check.
- **Accountant export:** monthly CSV (money in, money out with UTR/bill, material bought), owner only.
- **Who entered it** is now stored and shown for payments and payouts.
- **Database upgrade** for older workshop databases runs automatically without losing rows (tested).
- **Screens:** Settings screen; cancel/crossed-out entries; advance fields; price warning; "I paid the shop now"; report sections for price jumps, advances, cancellations; export button. Text 165 → 208 keys (EN = HI).
- **Fixed:** race when adding a customer during a new order; HEAD requests on `/healthz` and the page; wording ("1 orders").
- **Tests:** 19 → 32 backend tests + a full browser click-through.

### 2026-12-02 night — Phase 1b
- **Security:** new `routes/workshop_auth.py` (login, hashed passwords, hashed session tokens, HttpOnly/Strict cookie, lockout, owner-only user creation, setup code, terminal owner-creation). All workshop endpoints now require login; `business_id` removed from requests and taken from the login; every lookup checks business.
- **Labour & payouts:** tables `fw_workers`, `fw_payouts`; UPI needs 12-digit UTR; duplicate UTR/bill blocked; "no proof" flag.
- **Home:** `/summary` now returns the 6 numbers. **Weekly report:** `/reports/weekly`.
- **India time:** all "today" dates use IST; added `fw_stock_moves.moved_on` (auto-migration for older databases).
- **Tests:** rewritten, 9 → 19.
- **Phone app:** new `workshop.html` + `workshop-main.jsx` + `workshop.css`, manifest + chair icons, Vite builds both pages. Screens rewritten as 4 calm tabs (`WorkshopApp`, `StockTab`, `MoneyTab`, `LabourTab`), own `api.js`, `ui.jsx`, `styles.js`. Strings file rewritten (165 keys EN/HI).
- **Reverted** the earlier `App.jsx` changes: the old app is untouched; the workshop is its own app now.
- **Research:** `docs/research/Accord-Organising-Traditional-Business-Research.docx`.

### 2026-12-02 evening — Phase 1
- Created branch `furniture-mvp` from `main` (`158e377`).
- Added `routes/workshop_routes.py` (materials, moves, customers, orders, payments, summary) and 9 tests.
- `main.py`: +1 import, +1 `include_router` line.
- First web screens + English/Hindi strings; this tracker.

---

## 10. Next steps (in order)

1. **Krish:** run it on the Mac (`bash deploy/workshop/run_demo.sh`), click through, read the Hindi, review `git log main..furniture-mvp`.
2. **Krish:** create the Oracle Cloud account (India region) + DuckDNS name, then follow DEPLOY-FREE.md. I can help live once the server exists.
3. ~~Fix privacy item #4~~ Done 3 Dec. **Krish:** `git push -u origin furniture-mvp` (commits are ready locally).
4. Show it to the owner. Ask the 7 questions in the research report (section 8 there).
5. Next features: owner approval above a set amount (office worker enters, owner approves); edit orders/materials on screen; attendance per site; thekedar ledger; bill photo (needs secure storage); quotes; production stages.
