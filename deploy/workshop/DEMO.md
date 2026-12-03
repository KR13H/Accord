# Demo day — Accord Workshop

## Start (1 command, on your Mac)
```bash
cd ~/Developer/Accord
bash deploy/workshop/run_demo.sh
```
It prints three links:
- **This Mac:** http://localhost:8000
- **Phones on the same Wi-Fi:** http://<mac-ip>:8000. Allow incoming connections if macOS asks.
- **Public https link:** only if `cloudflared` is installed (`brew install cloudflared`). Anyone can open it on their phone while your Mac is running. It's a temporary Cloudflare "quick tunnel": fine for a demo, not for real business use.

Every start begins from a fresh copy of the demo data, so whatever people type during the demo is wiped next time.

**Logins (made-up demo business "Sharma Furniture & Interiors, Ludhiana"):**
| Who | Username | Password | Can |
|---|---|---|---|
| Owner | `rajesh` | `Teak-Shelf-Lamp-2026` | everything |
| Office staff | `pooja` | `Blue-Ledger-Kite-48` | everything except cancel entries, export, manage logins |

5 wrong passwords from one network lock that login for 15 minutes. At an event, type carefully, or give people the **staff** login and keep the owner login for yourself.

## 90-second demo (what to tap)
1. **Home:** "This is all the owner checks every morning: money to collect, money in and out this week, what's running low, deliveries due."
2. **Weekly report:** "Every Saturday the app tells him what to do." Point at:
   - "Collect ₹… from …"
   - **Price jump:** "Teak cost 28% more than last time. Check the bill."
   - **Payments with no proof:** cash with no UPI number or bill.
   - **Stock removed by 'fix count'**: who removed 2 ply sheets. "That's how material quietly disappears."
   - **Cancelled entries:** "Nothing can be deleted. A ₹60,000 typo was cancelled by the owner, with the reason, and it's still visible."
3. **Labour:** pay a worker by UPI. "Every UPI payment needs the 12-digit UPI reference. The same one can't be used twice."
4. **हिंदी button:** the whole app switches to Hindi.

## If the Wi-Fi fails
Use the screenshots in `docs/demo-screenshots/` (phone and tablet, English and Hindi).

## Rebuild the demo data (optional, needs pytest)
```bash
cd cloud-backend && rm ../demo/sharma-demo.db && python ../deploy/workshop/demo_seed.py ../demo/sharma-demo.db
```
