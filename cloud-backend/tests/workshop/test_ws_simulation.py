"""Business simulation: 'Sharma Furniture & Interiors', Ludhiana — 13 weeks of daily operations through the real API.

An independent shadow ledger (kept by this test, in exact paise and Decimal quantities) is compared with every number
the app shows, every Saturday. Fraud and mistake scenarios are built in. Time is simulated day by day."""
from __future__ import annotations

import csv
import io
import json
import os
import random
from dataclasses import dataclass, field
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from conftest import W, seed_users

START = date(2026, 8, 31)          # Monday
WEEKS = 13
OWNER_PW = "Teak-Shelf-Lamp-2026"
STAFF_PW = "Blue-Ledger-Kite-48"
SUP_PW = "Saw-Dust-Monsoon-77"

SUPPLIERS = ["Gupta Timber", "Ludhiana Ply House", "Bansal Hardware", "Arora Fabrics", "Singh Foam Industries",
             "Kapoor Paints", "Jain Traders", "Dhillon Building Material"]
MATERIALS = [  # name, category, unit, cost ₹, min, supplier index, opening
    ("Sheesham plank", "wood", "cft", 2400, 20, 0, 45), ("Teak plank", "wood", "cft", 3800, 12, 0, 25),
    ("Mango wood", "wood", "cft", 1500, 15, 0, 30), ("Rubber wood", "wood", "cft", 1300, 15, 0, 30),
    ("BWP ply 19mm", "plywood", "sheet", 3200, 25, 1, 60), ("MR ply 12mm", "plywood", "sheet", 1650, 20, 1, 40),
    ("Block board", "plywood", "sheet", 2400, 10, 1, 20), ("MDF 18mm", "plywood", "sheet", 1450, 15, 1, 30),
    ("Laminate 1mm", "plywood", "sheet", 950, 30, 1, 70), ("Velvet fabric", "fabric", "metre", 420, 40, 3, 90),
    ("Jute fabric", "fabric", "metre", 260, 30, 3, 60), ("Leatherette", "fabric", "metre", 380, 30, 3, 50),
    ("HR foam 40D", "foam", "sheet", 2100, 10, 4, 22), ("PU foam", "foam", "sheet", 1300, 10, 4, 20),
    ("Soft-close hinges", "hardware", "set", 380, 40, 2, 100), ("Drawer channel", "hardware", "set", 560, 30, 2, 70),
    ("Screws box", "hardware", "piece", 180, 25, 2, 60), ("Handles", "hardware", "set", 240, 40, 2, 90),
    ("Sofa legs", "hardware", "set", 650, 12, 2, 30), ("PU polish", "polish", "litre", 780, 25, 5, 60),
    ("Melamine polish", "polish", "litre", 520, 20, 5, 45), ("Thinner", "polish", "litre", 180, 30, 5, 70),
    ("Wood stain", "polish", "litre", 460, 10, 5, 25), ("Fevicol SH", "glue", "kg", 290, 25, 6, 60),
    ("Fevicol HeatX", "glue", "kg", 410, 15, 6, 30), ("Sandpaper", "other", "piece", 12, 200, 2, 500),
    ("Tile adhesive", "other", "kg", 22, 300, 7, 800), ("Cement bag", "other", "piece", 390, 30, 7, 70),
    ("Electrical wire", "other", "metre", 28, 300, 7, 900), ("Marble tile", "other", "sqft", 145, 200, 7, 500),
]
NAMES = ["Ramesh", "Suresh", "Mahesh", "Gurpreet", "Harjit", "Balwinder", "Rajinder", "Kuldeep", "Sukhwinder", "Manoj",
         "Raju", "Pappu", "Shankar", "Dinesh", "Mukesh", "Jaswinder", "Amarjit", "Lakhwinder", "Ravi", "Sonu", "Monu",
         "Deepak", "Pawan", "Kamal", "Vijay", "Sanjay", "Bittu", "Gopal", "Hari", "Mohan", "Pargat", "Nirmal", "Iqbal",
         "Salim", "Anwar", "Rafiq", "Bablu", "Chhotu", "Ajay", "Arjun", "Kishan", "Lalit", "Naresh"]
TRADES = [("carpenter", 16, (800, 1100)), ("polisher", 4, (700, 900)), ("upholsterer", 3, (750, 950)),
          ("electrician", 5, None), ("tiler", 6, (900, 1200)), ("mason", 4, (850, 1000)), ("helper", 5, (500, 600))]
CUSTOMERS = ["मेहता इंटीरियर्स", "Brewster Café", "Grand Walk Mall – Store 12", "Dr. Ahuja Clinic", "Kohli Sweets",
             "Sidhu Residence", "Hotel Royal Palms", "Bedi Opticals", "Garg Residence", "ਸਿੰਘ ਫਰਨੀਚਰ ਹਾਊਸ", "Urban Threads Boutique",
             "Malhotra Dental", "Chawla Residence", "The Book Nook", "Sharma Sweets Outlet", "Verma Residence",
             "Green Leaf Restaurant", "Arora Jewellers", "Dhaliwal Farmhouse", "Café Chai Point", "Khanna Residence",
             "Lotus Spa", "Bajwa Builders site office", "Sethi Pharmacy", "Gill Residence"]


def p(rupees) -> int:
    return int((Decimal(str(rupees)) * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def paise_of_qty(qty: Decimal, cost: int) -> Decimal:
    return qty * cost  # exact (may contain half paise)


def round_paise(x: Decimal) -> int:
    return int(x.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


@dataclass
class Shadow:
    orders: dict = field(default_factory=dict)
    payments: dict = field(default_factory=dict)
    materials: dict = field(default_factory=dict)
    moves: list = field(default_factory=list)
    workers: dict = field(default_factory=dict)
    payouts: dict = field(default_factory=dict)
    utrs: set = field(default_factory=set)

    def paid(self, oid):
        return sum(x["amount"] for x in self.payments.values() if x["order"] == oid and not x["voided"])

    def balance(self, oid):
        return self.orders[oid]["total"] - self.paid(oid)

    def advance(self, wid):
        rows = [x for x in self.payouts.values() if x["worker"] == wid and not x["voided"]]
        return sum(x["amount"] for x in rows if x["purpose"] == "advance") - sum(x["deducted"] for x in rows)


class Sim:
    def __init__(self, app, rnd):
        self.app, self.rnd, self.s = app, rnd, Shadow()
        self.day = START
        self.log = {"weeks": [], "attacks": [], "mismatches": [], "counts": {}, "refused_ok": 0, "requests": 0}
        self.utr_n = 400000000000
        self.bill_n = 1000

    # -------------------------------------------------- helpers
    def client(self, username, pw):
        c = TestClient(self.app, raise_server_exceptions=False)
        r = c.post(f"{W}/auth/login", json={"username": username, "password": pw})
        assert r.status_code == 200, r.text
        return c

    def call(self, c, method, path, body=None, params=None):
        self.log["requests"] += 1
        r = c.request(method, W + path, json=body, params=params)
        if r.status_code >= 500:
            self.log["mismatches"].append({"day": str(self.day), "what": f"server error {method} {path}", "detail": r.text[:200]})
        return r

    def utr(self):
        self.utr_n += self.rnd.randint(1, 97)
        return str(self.utr_n)

    def bill(self):
        self.bill_n += 1
        return f"B-{self.bill_n}"

    def attack(self, name, who, response, expected):
        ok = response.status_code in expected
        self.log["attacks"].append({"day": str(self.day), "scenario": name, "by": who, "expected": "/".join(map(str, expected)),
                                    "got": response.status_code, "blocked": ok})
        return ok

    def mismatch(self, what, app_value, shadow_value):
        self.log["mismatches"].append({"day": str(self.day), "what": what, "app": app_value, "shadow": shadow_value})

    # -------------------------------------------------- setup
    def setup(self):
        self.owner = self.client("rajesh", OWNER_PW)
        for u, n, pw in [("pooja", "Pooja (office)", STAFF_PW), ("vikram", "Vikram (site)", SUP_PW)]:
            r = self.call(self.owner, "POST", "/auth/users", {"username": u, "display_name": n, "password": pw, "role": "staff"})
            assert r.status_code == 201, r.text
        self.relogin()
        for name, cat, unit, cost, mn, sup, opening in MATERIALS:
            r = self.call(self.pooja, "POST", "/materials", {"name": name, "category": cat, "unit": unit, "opening_stock": opening,
                                                             "min_stock": mn, "cost_per_unit": cost, "supplier": SUPPLIERS[sup]})
            mid = r.json()["item"]["id"]
            self.s.materials[mid] = {"name": name, "unit": unit, "stock": Decimal(opening), "cost": p(cost), "min": Decimal(mn), "supplier": SUPPLIERS[sup]}
            self.s.moves.append({"m": mid, "type": "opening", "qty": Decimal(opening), "cost": p(cost), "date": self.day, "pct": None, "by": "Pooja (office)"})
        names = iter(NAMES)
        for trade, n, rate_range in TRADES:
            for _ in range(n):
                nm = next(names)
                if rate_range:
                    rate = self.rnd.randrange(rate_range[0], rate_range[1] + 1, 50)
                    body = {"name": nm, "trade": trade, "pay_type": "daily", "rate": rate, "phone": f"+91 98{self.rnd.randint(10000000, 99999999)}"}
                else:
                    rate = 0
                    body = {"name": nm, "trade": trade, "pay_type": "contract"}
                wid = self.call(self.pooja, "POST", "/workers", body).json()["id"]
                self.s.workers[wid] = {"name": nm, "trade": trade, "rate": rate, "pay": body["pay_type"], "active": True}
        for nm, rate in [("Satnam (head mistri)", 32000), ("Bhola (driver)", 18000)]:
            wid = self.call(self.pooja, "POST", "/workers", {"name": nm, "trade": "other", "pay_type": "monthly", "rate": rate}).json()["id"]
            self.s.workers[wid] = {"name": nm, "trade": "other", "rate": rate, "pay": "monthly", "active": True}
        self.customers = []
        for nm in CUSTOMERS:
            cid = self.call(self.pooja, "POST", "/customers", {"name": nm, "city": "Ludhiana"}).json()["item"]["id"]
            self.customers.append((cid, nm))

    def relogin(self):
        self.pooja = self.client("pooja", STAFF_PW)
        self.vikram = self.client("vikram", SUP_PW)
        self.owner = self.client("rajesh", OWNER_PW)

    # -------------------------------------------------- business actions
    def record_payment(self, c, oid, amount, method=None):
        method = method or self.rnd.choices(["upi", "cash", "bank", "cheque"], [55, 25, 15, 5])[0]
        r = self.call(c, "POST", f"/orders/{oid}/payments", {"amount": amount / 100, "method": method})
        if r.status_code == 201:
            pid = max(x["id"] for x in self.call(self.owner, "GET", f"/orders/{oid}").json()["item"]["payments"])
            self.s.payments[pid] = {"order": oid, "amount": amount, "method": method, "date": self.day, "voided": False, "voided_on": None}
            return pid
        return None

    def new_order(self):
        cid, cname = self.rnd.choice(self.customers)
        kind = self.rnd.choices(["set", "fitout", "chairs"], [5, 2, 3])[0]
        total = {"set": self.rnd.randint(40, 350) * 1000, "fitout": self.rnd.randint(200, 900) * 1000, "chairs": self.rnd.randint(12, 80) * 1000}[kind]
        total += self.rnd.choice([0, 0, 500, 250, 99])  # odd amounts too
        status = "quote" if self.rnd.random() < 0.12 else "confirmed"
        due = self.day + timedelta(days=self.rnd.randint(12, 45))
        title = {"set": "Dining + bedroom set", "fitout": "Store fit-out (furniture, electrical, tiles)", "chairs": f"{self.rnd.randint(6, 40)} custom chairs"}[kind]
        r = self.call(self.pooja, "POST", "/orders", {"customer_id": cid, "title": title, "total_amount": total, "status": status, "due_date": due.isoformat()})
        oid = r.json()["item"]["id"]
        self.s.orders[oid] = {"total": p(total), "status": status, "due": due, "customer": cname, "title": title, "created": self.day, "kind": kind,
                              "deliver_on": due + timedelta(days=self.rnd.choice([0, 0, 0, 1, 3, 6])), "electrician": kind == "fitout"}
        if status == "confirmed" and self.rnd.random() < 0.8:
            adv = round_paise(Decimal(p(total)) * Decimal(self.rnd.choice(["0.3", "0.4", "0.5"])))
            self.record_payment(self.pooja, oid, adv)

    def use_materials(self):
        active = [o for o, x in self.s.orders.items() if x["status"] == "confirmed"]
        for _ in range(min(len(active), self.rnd.randint(2, 6))):
            mid = self.rnd.choice(list(self.s.materials))
            m = self.s.materials[mid]
            qty = Decimal(self.rnd.choice(["1", "2", "2.5", "3", "4", "0.5", "5", "7.5"]))
            if m["unit"] in ("kg", "metre", "piece", "sqft") and m["min"] >= 100:
                qty *= 20
            r = self.call(self.vikram, "POST", f"/materials/{mid}/moves", {"move_type": "use", "quantity": float(qty), "note": "for order"})
            if qty <= m["stock"]:
                if r.status_code != 201:
                    self.mismatch(f"use {m['name']} refused", r.status_code, 201)
                else:
                    m["stock"] -= qty
                    self.s.moves.append({"m": mid, "type": "use", "qty": -qty, "cost": m["cost"], "date": self.day, "pct": None, "by": "Vikram (site)"})
            else:
                if r.status_code == 422:
                    self.log["refused_ok"] += 1
                else:
                    self.mismatch(f"use more than stock of {m['name']} accepted", r.status_code, 422)

    def restock(self):
        for mid, m in self.s.materials.items():
            if m["stock"] > m["min"]:
                continue
            qty = (m["min"] * Decimal(self.rnd.choice(["1.5", "2", "2.5"]))).quantize(Decimal("1"))
            inflated = self.rnd.random() < 0.08
            factor = Decimal(self.rnd.choice(["1.18", "1.22", "1.3", "1.35"])) if inflated else Decimal(self.rnd.choice(["0.97", "1", "1", "1.02", "1.04"]))
            new_cost = round_paise(Decimal(m["cost"]) * factor)
            body = {"move_type": "purchase", "quantity": float(qty), "unit_cost": new_cost / 100}
            how = self.rnd.choices(["shop_upi", "shop_cash", "worker"], [60, 20, 20])[0]
            amount = round_paise(qty * new_cost)
            if how == "shop_upi":
                utr = self.utr()
                body["shop_payment"] = {"amount": amount / 100, "method": "upi", "utr": utr, "shop": m["supplier"]}
            elif how == "shop_cash":
                b = self.bill()
                body["shop_payment"] = {"amount": amount / 100, "method": "cash", "bill_no": b, "shop": m["supplier"]}
            r = self.call(self.pooja, "POST", f"/materials/{mid}/moves", body)
            if r.status_code != 201:
                self.mismatch(f"purchase of {m['name']} failed", r.status_code, r.text[:120])
                continue
            pct = round((new_cost - m["cost"]) * 100 / m["cost"], 1) if m["cost"] > 0 else None
            if r.json().get("price_change_pct") != pct:
                self.mismatch(f"price change % for {m['name']}", r.json().get("price_change_pct"), pct)
            self.s.moves.append({"m": mid, "type": "purchase", "qty": qty, "cost": new_cost, "date": self.day, "pct": pct, "by": "Pooja (office)"})
            m["stock"] += qty
            m["cost"] = new_cost
            if how in ("shop_upi", "shop_cash"):
                po = max(x["id"] for x in self.call(self.owner, "GET", "/payouts", params={"limit": 1}).json()["items"])
                sp = body["shop_payment"]
                self.s.payouts[po] = {"worker": None, "payee": m["supplier"], "amount": amount, "purpose": "material", "method": sp["method"],
                                      "utr": sp.get("utr"), "bill": sp.get("bill_no"), "date": self.day, "voided": False, "deducted": 0, "voided_on": None}
            else:  # a carpenter buys it with cash and is paid back against the bill
                wid = self.rnd.choice([w for w, x in self.s.workers.items() if x["active"] and x["trade"] == "carpenter"])
                self.payout(wid, amount, "material", "cash", bill=self.bill(), shop=m["supplier"])

    def payout(self, wid, amount, purpose, method, bill=None, shop=None, deduct=0, c=None):
        body = {"worker_id": wid, "amount": amount / 100, "purpose": purpose, "method": method, "deduct_advance": deduct / 100}
        utr = None
        if method == "upi":
            utr = self.utr()
            body["utr"] = utr
        if bill:
            body["bill_no"], body["bill_shop"] = bill, shop
        r = self.call(c or self.pooja, "POST", "/payouts", body)
        if r.status_code != 201:
            self.mismatch(f"payout {purpose} to worker {wid} failed", r.status_code, r.text[:160])
            return None
        po = r.json()["item"]["id"]
        self.s.payouts[po] = {"worker": wid, "payee": self.s.workers[wid]["name"], "amount": amount, "purpose": purpose, "method": method,
                              "utr": utr, "bill": bill.upper() if bill else None, "date": self.day, "voided": False, "deducted": deduct, "voided_on": None}
        return po

    def daily_attendance(self):
        for wid, w in self.s.workers.items():
            if w["active"] and w["pay"] == "daily" and self.rnd.random() < 0.88:
                w.setdefault("days", 0)
                w["days"] += 1
            if w["active"] and self.rnd.random() < 0.025 and self.s.advance(wid) < p(8000):
                self.payout(wid, p(self.rnd.choice([1000, 1500, 2000, 3000, 5000])), "advance", self.rnd.choice(["cash", "cash", "upi"]))

    def saturday_wages(self):
        for wid, w in self.s.workers.items():
            days = w.pop("days", 0)
            if not w["active"] or w["pay"] != "daily" or days == 0:
                continue
            earned = p(w["rate"]) * days
            deduct = min(self.s.advance(wid), earned // 2)
            method = self.rnd.choices(["upi", "cash", "bank"], [70, 25, 5])[0]
            self.payout(wid, earned - deduct, "wage", method, deduct=deduct)

    def monthly_salaries(self):
        for wid, w in self.s.workers.items():
            if w["active"] and w["pay"] == "monthly":
                self.payout(wid, p(w["rate"]), "wage", "bank")

    def deliveries_and_collections(self):
        for oid, o in self.s.orders.items():
            if o["status"] == "quote" and self.day == o["created"] + timedelta(days=5):
                if self.rnd.random() < 0.6:
                    r = self.call(self.owner, "PATCH", f"/orders/{oid}", {"status": "confirmed"})
                    if r.status_code == 200:
                        o["status"] = "confirmed"
            if o["status"] == "confirmed" and self.day == o["deliver_on"]:
                r = self.call(self.owner, "PATCH", f"/orders/{oid}", {"status": "delivered", "stage": "delivered"})
                if r.status_code == 200:
                    o["status"] = "delivered"
                    o["delivered_on"] = self.day
                    if o["electrician"]:
                        elec = self.rnd.choice([w for w, x in self.s.workers.items() if x["trade"] == "electrician" and x["active"]])
                        self.payout(elec, p(self.rnd.randint(8, 25) * 1000), "wage", "upi")
                    bal = self.s.balance(oid)
                    if bal > 0 and self.rnd.random() < 0.65:
                        self.record_payment(self.pooja, oid, bal)
                    elif bal > 0 and self.rnd.random() < 0.5:
                        self.record_payment(self.pooja, oid, bal // 2)
            if o["status"] in ("confirmed", "delivered") and self.rnd.random() < 0.04:
                bal = self.s.balance(oid)
                if bal > 0:
                    self.record_payment(self.pooja, oid, min(bal, p(self.rnd.randint(5, 60) * 1000)))

    # -------------------------------------------------- fraud & mistake scenarios
    def scenarios(self, week, weekday):
        if weekday != 2:  # Wednesdays
            return
        workers = [w for w, x in self.s.workers.items() if x["active"]]
        if week == 2:
            used = next(x["utr"] for x in self.s.payouts.values() if x["utr"])
            r = self.call(self.pooja, "POST", "/payouts", {"worker_id": workers[0], "amount": 900, "method": "upi", "utr": used})
            self.attack("Reused UPI reference (copy-paste of an old payment)", "Pooja", r, {409})
        if week == 3:
            mid = next(m for m, x in self.s.materials.items() if x["name"] == "Teak plank")
            r = self.call(self.vikram, "POST", f"/materials/{mid}/moves", {"move_type": "use", "quantity": 500})
            self.attack("Use 500 cft teak (far more than in stock)", "Vikram", r, {422})
        if week == 4:
            pid = next(iter(self.s.payments))
            r = self.call(self.pooja, "POST", f"/payments/{pid}/void", {"reason": "customer asked"})
            self.attack("Staff tries to cancel a customer payment", "Pooja", r, {403})
            r = self.call(self.pooja, "GET", "/export.csv", params={"month": "2026-09"})
            self.attack("Staff tries to download the accountant export", "Pooja", r, {403})
        if week == 5:
            b = self.bill()
            self.payout(workers[1], p(1800), "material", "cash", bill=b, shop="Bansal Hardware")
            r = self.call(self.pooja, "POST", "/payouts", {"worker_id": workers[2], "amount": 1800, "purpose": "material", "method": "cash", "bill_no": b.lower(), "bill_shop": "bansal hardware"})
            self.attack("Same hardware bill claimed again by another worker", "Pooja", r, {409})
        if week == 6:
            oid = next(o for o, x in self.s.orders.items() if x["status"] == "confirmed" and self.s.balance(o) > p(20000))
            new_total = (self.s.orders[oid]["total"] - p(15000)) / 100
            r = self.call(self.pooja, "PATCH", f"/orders/{oid}", {"total_amount": new_total})
            if not self.attack("Staff lowers an order total by ₹15,000 (pocketing cash)", "Pooja", r, {403}) and r.status_code == 200:
                self.s.orders[oid]["total"] -= p(15000)
        if week == 7:
            wid = workers[3]
            po = self.payout(wid, p(80000), "wage", "cash", c=self.pooja)   # typo: ₹80,000 instead of ₹800
            r = self.call(self.owner, "POST", f"/payouts/{po}/void", {"reason": "typed 80000 instead of 800"})
            self.attack("Owner cancels a typo payout (allowed)", "Rajesh", r, {200})
            if r.status_code == 200:
                self.s.payouts[po]["voided"], self.s.payouts[po]["voided_on"] = True, self.day
            self.payout(wid, p(800), "wage", "cash", c=self.pooja)
        if week == 8:
            leaver = workers[5]
            r = self.call(self.owner, "PATCH", f"/workers/{leaver}", {"active": False})
            self.s.workers[leaver]["active"] = False
            self.s.workers[leaver].pop("days", None)
            r = self.call(self.pooja, "POST", "/payouts", {"worker_id": leaver, "amount": 4000, "method": "cash", "purpose": "wage"})
            self.attack("Wages for a worker who already left (ghost worker)", "Pooja", r, {422})
        if week == 9:
            oid = next(o for o, x in self.s.orders.items() if x["status"] in ("confirmed", "delivered") and self.s.balance(o) > 0)
            r = self.call(self.pooja, "POST", f"/orders/{oid}/payments", {"amount": (self.s.balance(oid) + p(5000)) / 100})
            self.attack("Customer payment bigger than what they owe", "Pooja", r, {422})
        if week == 10:
            oid = next(o for o, x in self.s.orders.items() if x["status"] in ("confirmed", "delivered") and self.s.balance(o) > p(1000))
            future = (self.day + timedelta(days=10)).isoformat()
            r = self.call(self.pooja, "POST", f"/orders/{oid}/payments", {"amount": 1000, "paid_on": future, "method": "cash"})
            if not self.attack("Payment dated 10 days in the future", "Pooja", r, {422}) and r.status_code == 201:
                pid = max(x["id"] for x in self.call(self.owner, "GET", f"/orders/{oid}").json()["item"]["payments"])
                self.s.payments[pid] = {"order": oid, "amount": p(1000), "method": "cash", "date": self.day + timedelta(days=10), "voided": False, "voided_on": None}
        if week == 11:
            mid = next(m for m, x in self.s.materials.items() if x["name"] == "BWP ply 19mm")
            m = self.s.materials[mid]
            new = m["stock"] - 3
            r = self.call(self.vikram, "POST", f"/materials/{mid}/moves", {"move_type": "adjust", "quantity": float(new)})
            self.attack("Supervisor 'fixes count' 3 ply sheets lower (hides theft) — must show in report", "Vikram", r, {201})
            if r.status_code == 201:
                self.s.moves.append({"m": mid, "type": "adjust", "qty": new - m["stock"], "cost": m["cost"], "date": self.day, "pct": None, "by": "Vikram (site)"})
                m["stock"] = new
                self.theft_week_end = self.week_end(self.day)

    @staticmethod
    def week_end(d):
        return d + timedelta(days=(5 - d.weekday()) % 7)

    # -------------------------------------------------- reconciliation
    def reconcile(self, end: date):
        start = end - timedelta(days=6)
        inwk = lambda d: start <= d <= end
        checks = {}

        def eq(name, app_val, shadow_val):
            ok = app_val == shadow_val
            checks[name] = ok
            if not ok:
                self.mismatch(f"week {end}: {name}", app_val, shadow_val)

        rep = self.call(self.owner, "GET", "/reports/weekly", params={"end": end.isoformat()}).json()
        sm = self.call(self.owner, "GET", "/summary").json() if end == self.day else None
        live_pay = [x for x in self.s.payments.values() if not x["voided"] and inwk(x["date"])]
        live_out = [x for x in self.s.payouts.values() if not x["voided"] and inwk(x["date"])]
        eq("money in", p(rep["money_in"]["total"]), sum(x["amount"] for x in live_pay))
        by_m = {}
        for x in live_pay:
            by_m[x["method"]] = by_m.get(x["method"], 0) + x["amount"]
        eq("money in by method", {k: p(v) for k, v in rep["money_in"]["by_method"].items()}, by_m)
        eq("money out", p(rep["money_out"]["total"]), sum(x["amount"] for x in live_out))
        by_p = {}
        for x in live_out:
            by_p[x["purpose"]] = by_p.get(x["purpose"], 0) + x["amount"]
        eq("money out by purpose", {k: p(v) for k, v in rep["money_out"]["by_purpose"].items()}, by_p)
        eq("net cash", p(rep["net_cash"]), sum(x["amount"] for x in live_pay) - sum(x["amount"] for x in live_out))
        counted = [o for o in self.s.orders.values() if o["status"] in ("confirmed", "delivered")]
        new = [o for o in counted if inwk(o["created"])]
        eq("new orders", (rep["new_orders"]["count"], p(rep["new_orders"]["value"])), (len(new), sum(o["total"] for o in new)))
        dues = sum(max(self.s.balance(i), 0) for i, o in self.s.orders.items() if o["status"] in ("confirmed", "delivered") and self.s.balance(i) > 0)
        eq("total dues", p(rep["dues"]["total"]), dues)
        overdue = sum(1 for o in self.s.orders.values() if o["status"] == "confirmed" and o["due"] < end)
        nxt = sum(1 for o in self.s.orders.values() if o["status"] == "confirmed" and end <= o["due"] <= end + timedelta(days=7))
        eq("deliveries late / next 7 days", (rep["deliveries"]["overdue"], rep["deliveries"]["next_7_days"]), (overdue, nxt))
        bought = round_paise(sum((paise_of_qty(m["qty"], m["cost"]) for m in self.s.moves if m["type"] == "purchase" and inwk(m["date"])), Decimal(0)))
        used = round_paise(sum((paise_of_qty(-m["qty"], m["cost"]) for m in self.s.moves if m["type"] == "use" and inwk(m["date"])), Decimal(0)))
        eq("stock bought value", p(rep["stock"]["bought_value"]), bought)
        eq("stock used value", p(rep["stock"]["used_value"]), used)
        low = sorted(x["name"] for x in self.s.materials.values() if x["stock"] <= x["min"] and x["min"] > 0)
        eq("low stock list", sorted(x["name"] for x in rep["stock"]["low"]), low)
        jumps = sorted(m["pct"] for m in self.s.moves if m["type"] == "purchase" and m["pct"] is not None and m["pct"] >= 15 and inwk(m["date"]))
        eq("price jumps flagged", sorted(j["change_pct"] for j in rep["price_jumps"]), jumps)
        adv = sum(max(self.s.advance(w), 0) for w in self.s.workers if self.s.advance(w) > 0)
        eq("advances pending", p(rep["advances"]["total"]), adv)
        noproof = [x for x in live_out if not x["utr"] and not x["bill"] and x["method"] != "bank"]
        eq("payments without proof", (len(rep["payouts_without_proof"]), sum(p(x["amount"]) for x in rep["payouts_without_proof"])),
           (len(noproof), sum(x["amount"] for x in noproof)))
        voided = sum(1 for x in list(self.s.payouts.values()) + list(self.s.payments.values()) if x["voided"] and inwk(x["voided_on"]))
        eq("cancelled entries", rep["voided_count"], voided)
        if sm is not None:
            week_pay = sum(x["amount"] for x in self.s.payments.values() if not x["voided"] and start <= x["date"])
            week_out = sum(x["amount"] for x in self.s.payouts.values() if not x["voided"] and start <= x["date"])
            eq("home: to collect", p(sm["total_due"]), dues)
            eq("home: received 7 days", p(sm["received_7d"]), week_pay)
            eq("home: paid out 7 days", p(sm["paid_out_7d"]), week_out)
            eq("home: low stock count", sm["low_stock_count"], len(low))
            value = sum(round_paise(paise_of_qty(m["stock"], m["cost"])) for m in self.s.materials.values())
            eq("home: stock value", p(sm["stock_value"]), value)
            app_stock = {m["id"]: Decimal(str(m["current_stock"])) for m in self.call(self.owner, "GET", "/materials").json()["items"]}
            eq("every material's stock", app_stock, {k: v["stock"] for k, v in self.s.materials.items()})
            app_adv = {w["id"]: p(w["advance_pending"]) for w in self.call(self.owner, "GET", "/workers").json()["items"]}
            eq("every worker's pending advance", app_adv, {w: max(self.s.advance(w), 0) for w in self.s.workers})
        self.log["weeks"].append({"week_end": str(end), "checks": len(checks), "passed": sum(checks.values()), "failed": [k for k, v in checks.items() if not v]})
        return rep

    # -------------------------------------------------- the run
    def run(self):
        self.setup()
        old_session = None
        for week in range(WEEKS):
            for weekday in range(7):
                self.day = START + timedelta(days=week * 7 + weekday)
                if weekday == 0:
                    if week == 1:
                        old_session = self.pooja
                    self.relogin()
                if week == 2 and weekday == 3 and old_session is not None:
                    r = old_session.get(f"{W}/summary")
                    self.attack("8-day-old login session reused", "(old phone)", r, {401})
                if weekday == 6:
                    continue  # Sunday closed
                if self.day.day == 7 or (self.day.day == 8 and weekday == 0):
                    self.monthly_salaries()
                if self.rnd.random() < 0.45:
                    self.new_order()
                self.daily_attendance()
                self.use_materials()
                self.restock()
                self.deliveries_and_collections()
                self.scenarios(week, weekday)
                if weekday == 5:
                    self.saturday_wages()
                    rep = self.reconcile(self.day)
                    if getattr(self, "theft_week_end", None) == self.day:
                        self.theft_report = rep
        self.check_exports()
        self.log["counts"] = {
            "workers": len(self.s.workers), "materials": len(self.s.materials), "customers": len(self.customers),
            "orders": len(self.s.orders), "customer_payments": len(self.s.payments), "payouts": len(self.s.payouts),
            "stock_moves": len(self.s.moves), "money_in_rs": sum(x["amount"] for x in self.s.payments.values() if not x["voided"]) / 100,
            "money_out_rs": sum(x["amount"] for x in self.s.payouts.values() if not x["voided"]) / 100,
        }

    def check_exports(self):
        for month in ["2026-09", "2026-10", "2026-11"]:
            text = self.call(self.owner, "GET", "/export.csv", params={"month": month}).content.decode("utf-8-sig")
            rows = list(csv.DictReader(io.StringIO(text)))
            in_csv = sum(p(r["Amount (Rs)"]) for r in rows if r["Type"].startswith("Money in") and not r["Note"].startswith("CANCELLED"))
            out_csv = -sum(p(r["Amount (Rs)"]) for r in rows if r["Type"] == "Money out" and not r["Note"].startswith("CANCELLED"))
            in_sh = sum(x["amount"] for x in self.s.payments.values() if not x["voided"] and x["date"].isoformat().startswith(month))
            out_sh = sum(x["amount"] for x in self.s.payouts.values() if not x["voided"] and x["date"].isoformat().startswith(month))
            self.log.setdefault("exports", []).append({"month": month, "rows": len(rows), "money_in_ok": in_csv == in_sh, "money_out_ok": out_csv == out_sh})
            if in_csv != in_sh:
                self.mismatch(f"export {month} money in", in_csv, in_sh)
            if out_csv != out_sh:
                self.mismatch(f"export {month} money out", out_csv, out_sh)


@pytest.fixture(scope="module")
def sim(tmp_path_factory):
    import importlib

    from routes import workshop_auth
    from routes import workshop_routes as wr
    mp = pytest.MonkeyPatch()
    db = tmp_path_factory.mktemp("sim") / "sharma.db"
    mp.setenv("WORKSHOP_DB_PATH", str(db))
    mp.delenv("WORKSHOP_STATIC_DIR", raising=False)
    mp.setattr(workshop_auth, "PBKDF2_ROUNDS", 1000)
    import workshop_server
    importlib.reload(workshop_server)
    workshop_server.RATE_LIMITS.update(api=(10**9, 60), login=(10**9, 60))
    seed_users(workshop_server.get_conn, [("sharma-furniture", "rajesh", "owner")])
    from routes.workshop_auth import hash_password
    conn = workshop_server.get_conn()
    conn.execute("UPDATE fw_users SET password_hash = ?, display_name = 'Rajesh Sharma'", (hash_password(OWNER_PW),))
    conn.commit()
    conn.close()
    s = Sim(workshop_server.app, random.Random(int(os.getenv("WS_SIM_SEED", "20261203"))))
    clock = {"now": START}
    from datetime import datetime, timezone
    mp.setattr(wr, "ist_today", lambda: s.day)
    mp.setattr(wr, "_now", lambda: f"{s.day.isoformat()}T06:30:00+00:00")
    mp.setattr(workshop_auth, "_utcnow", lambda: datetime(s.day.year, s.day.month, s.day.day, 6, 30, tzinfo=timezone.utc))
    try:
        s.run()
    finally:
        mp.undo()
    out = os.getenv("WS_SIM_REPORT")
    if out:
        Path(out).write_text(json.dumps(s.log, indent=1, ensure_ascii=False, default=str))
    return s


def test_sim_runs_13_weeks_without_server_errors(sim):
    """The whole 13-week business runs through the API with zero server errors (no 500s)."""
    errors = [m for m in sim.log["mismatches"] if m["what"].startswith("server error")]
    assert errors == [], errors[:3]
    assert len(sim.log["weeks"]) == WEEKS


def test_sim_scale_is_realistic(sim):
    """Scale check: 45 workers, 30 materials, 25 customers, dozens of orders, hundreds of payouts and payments."""
    c = sim.log["counts"]
    assert c["workers"] == 45 and c["materials"] == 30 and c["customers"] == 25
    assert c["orders"] >= 25 and c["payouts"] >= 400 and c["customer_payments"] >= 40


def test_sim_weekly_report_matches_shadow_ledger_every_week(sim):
    """Every Saturday for 13 weeks, every weekly-report number equals the independent shadow ledger exactly."""
    bad = [(w["week_end"], w["failed"]) for w in sim.log["weeks"] if w["failed"]]
    assert bad == [], bad[:4]


def test_sim_home_screen_numbers_exact(sim):
    """Home screen's 6 numbers and stock value equal the shadow ledger every Saturday (to the paisa)."""
    bad = [m for m in sim.log["mismatches"] if m["what"].split(": ", 1)[-1].startswith("home:")]
    assert bad == [], bad[:4]


def test_sim_stock_and_advances_exact_per_item(sim):
    """Every material's stock and every worker's pending advance match the shadow ledger every week."""
    bad = [m for m in sim.log["mismatches"] if "every material" in m["what"] or "every worker" in m["what"]]
    assert bad == [], [b["what"] for b in bad[:4]]


def test_sim_fraud_and_mistake_scenarios_handled(sim):
    """Every fraud/mistake scenario (reused UPI, duplicate bill, staff cancel/export, lowering totals, ghost worker, overpayment, future date, old session) is blocked; legitimate owner corrections work."""
    failed = [a for a in sim.log["attacks"] if not a["blocked"]]
    assert len(sim.log["attacks"]) >= 11
    assert failed == [], failed


def test_sim_count_fix_theft_visible_in_report(sim):
    """A supervisor quietly lowering the ply count shows up in that week's report: what, how much, value, and who."""
    rep = sim.theft_report
    adj = rep.get("stock_adjustments")
    assert adj is not None, "report has no stock_adjustments section"
    lost = [a for a in adj["items"] if a["material"] == "BWP ply 19mm"]
    assert lost and lost[0]["quantity"] == -3 and lost[0]["entered_by"] == "Vikram (site)"
    assert adj["lost_value"] > 0
    assert any(a["type"] == "stock_lost" for a in rep["actions"])


def test_sim_business_rules_never_broken(sim):
    """No order is ever paid more than its total, no stock goes negative, no advance goes negative."""
    s = sim.s
    assert all(s.paid(o) <= x["total"] for o, x in s.orders.items())
    assert all(m["stock"] >= 0 for m in s.materials.values())
    assert all(s.advance(w) >= 0 for w in s.workers)
    assert not [m for m in sim.log["mismatches"] if "accepted" in m["what"] or "refused" in m["what"]]


def test_sim_monthly_exports_add_up(sim):
    """Accountant CSV for Sep, Oct, Nov: money in and money out totals equal the shadow ledger exactly."""
    assert sim.log["exports"] and all(e["money_in_ok"] and e["money_out_ok"] for e in sim.log["exports"]), sim.log["exports"]
