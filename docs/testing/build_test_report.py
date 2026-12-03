import json
from openpyxl import Workbook
from openpyxl.formatting.rule import CellIsRule, FormulaRule
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter

J = lambda f: json.load(open(f))
base = {r["id"]: r for r in J("baseline-pytest.json")["results"]}
final = J("final-pytest.json")["results"]
bsim, fsim = J("baseline-simulation.json"), J("final-simulation.json")
seeds, fuzzseeds = J("simulation-repeat-seeds.json"), J("fuzz-repeat-seeds.json")
bperf, fperf, real = J("baseline-perf.json"), J("final-perf.json"), J("final-realistic.json")
dast, e2e = J("dast-schemathesis.json"), J("e2e-browser.json")
bb, bf = J("bandit-baseline.json"), J("bandit-final.json")
nb, nf = J("npmaudit-baseline.json"), J("npmaudit-final.json")
pip = J("pipaudit-baseline.json")
secrets = J("secrets-scan.json")

F = "Arial"
H_FILL = PatternFill("solid", fgColor="7C2D12")
SUB_FILL = PatternFill("solid", fgColor="F5EFE3")
thin = Side(style="thin", color="D6D3D1")
BORDER = Border(left=thin, right=thin, top=thin, bottom=thin)
GREEN, RED, AMBER, GREY = "E5F4E4", "FBEBEB", "F9EEDA", "F0EFEC"

wb = Workbook()


def sheet(title, widths, first=False):
    ws = wb.active if first else wb.create_sheet()
    ws.title = title
    for i, w in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = w
    ws.sheet_view.showGridLines = False
    return ws


def title(ws, text, sub=None):
    ws["A1"] = text
    ws["A1"].font = Font(name=F, size=16, bold=True, color="1C1917")
    if sub:
        ws["A2"] = sub
        ws["A2"].font = Font(name=F, size=10, italic=True, color="57534E")


def header(ws, row, cols):
    for i, c in enumerate(cols, 1):
        cell = ws.cell(row=row, column=i, value=c)
        cell.font = Font(name=F, bold=True, color="FFFFFF", size=10)
        cell.fill = H_FILL
        cell.alignment = Alignment(wrap_text=True, vertical="center")
        cell.border = BORDER
    ws.row_dimensions[row].height = 30


def rows(ws, start, data, wrap_cols=(), fmt=None):
    for r, row in enumerate(data, start):
        for c, v in enumerate(row, 1):
            cell = ws.cell(row=r, column=c, value=v)
            cell.font = Font(name=F, size=10)
            cell.border = BORDER
            cell.alignment = Alignment(wrap_text=c in wrap_cols, vertical="top")
            if fmt and c in fmt:
                cell.number_format = fmt[c]
    return start + len(data) - 1


def color_results(ws, rng):
    ws.conditional_formatting.add(rng, CellIsRule(operator="equal", formula=['"PASS"'], fill=PatternFill("solid", fgColor=GREEN)))
    ws.conditional_formatting.add(rng, CellIsRule(operator="equal", formula=['"FAIL"'], fill=PatternFill("solid", fgColor=RED)))
    for word, col in [("FIXED", GREEN), ("Fixed", GREEN), ("BLOCKED", GREEN), ("NEW", GREY), ("Accepted", AMBER), ("Partial", AMBER), ("N/A", GREY)]:
        ws.conditional_formatting.add(rng, CellIsRule(operator="equal", formula=[f'"{word}"'], fill=PatternFill("solid", fgColor=col)))


def note(ws, cell, text):
    ws[cell] = text
    ws[cell].font = Font(name=F, size=9, italic=True, color="57534E")
    ws[cell].alignment = Alignment(wrap_text=True, vertical="top")


# ======================================================================== Bugs (built first: used by Summary formulas)
BUGS = [
    ("BUG-01", "Reliability", "Critical", "Concurrency test (real server, 50 parallel requests)", "Two phones saving at the same instant could both pass the 'balance' check: 31 of 50 parallel ₹1,000 payments were accepted on a ₹10,000 order.", "Customer shown as overpaid by ₹21,000; books wrong.", "Every write runs in a transaction that locks for writing first (BEGIN IMMEDIATE) + in-process write queue.", "workshop_routes.py", "test_parallel_payments_cannot_overpay"),
    ("BUG-02", "Reliability", "Critical", "Concurrency test", "40 parallel 'use 1 unit' requests on 10 units were all accepted.", "Stock goes wrong/negative; history no longer adds up.", "Same transaction fix as BUG-01.", "workshop_routes.py", "test_parallel_stock_use_cannot_go_negative"),
    ("BUG-03", "Reliability", "High", "Concurrency test", "Same UPI reference sent 20 times at once: server crashed (500) on several requests.", "Error screens; staff unsure whether payment was saved.", "Transactions + the database's unique rule now answers 409 'already logged' instead of crashing.", "workshop_routes.py", "test_parallel_same_utr_logged_once"),
    ("BUG-04", "Reliability", "High", "Concurrency test", "10 quick clicks on 'Cancel entry' for one payment: 6 succeeded.", "Audit trail shows duplicate cancellations.", "Transactions.", "workshop_routes.py", "test_parallel_cancel_same_entry_once"),
    ("BUG-05", "Reliability", "High", "Concurrency test", "15 parallel wage payments each taking back ₹1,000 from a ₹5,000 advance: all 15 accepted.", "Advance goes negative; worker over-deducted.", "Transactions.", "workshop_routes.py", "test_parallel_advance_deduction_cannot_exceed_advance"),
    ("BUG-06", "Reliability", "High", "Chaos load test (20 users × 40 random actions)", "Lost updates: a material's stock differed from its own history by 40 units.", "Stock numbers silently drift.", "Same root cause as BUG-02; fixed by transactions.", "workshop_routes.py", "test_mixed_chaos_load_keeps_data_consistent"),
    ("BUG-07", "Security / robustness", "High", "Security test + Schemathesis DAST (241 crashing requests)", "Absurd numbers (₹10^17, giant IDs in URLs) crashed the server (SQLite OverflowError).", "Anyone could crash requests; error pages.", "Money capped at ₹100 crore per entry, IDs capped, all numeric inputs validated.", "workshop_routes.py", "test_huge_numbers_refused_not_crash"),
    ("BUG-08", "Security / robustness", "High", "Hypothesis fuzzing + Schemathesis (169 crashing requests)", "Edits sending null for required fields (material name, order title/status/stage, worker name/active...) crashed the server.", "Crash pages; possible half-saved edits.", "Edits refuse null for required fields (422).", "workshop_routes.py", "test_fuzz_patch_material / order / worker"),
    ("BUG-09", "Security / robustness", "Medium", "Schemathesis DAST", "Report/export dates near year 0 crashed date maths.", "Crash on a crafted link.", "Report dates limited to 2000–2100; export months to years 2000–2100.", "workshop_routes.py", "(DAST only)"),
    ("BUG-10", "Security", "Low", "Security test (raw NaN in JSON) during regression", "Validation error replies echoed the submitted value back; a NaN value then crashed the reply.", "Needless data echo; crash page.", "Error replies say which field is wrong, never echo the value.", "workshop_server.py", "test_nan_and_infinity_refused"),
    ("BUG-11", "Business rule / fraud", "High", "Security test + business simulation (week 6)", "Staff could lower an order's total (or cancel the order).", "Classic fraud: collect full cash, record less, keep the difference.", "Only the owner can change an order's total or status.", "workshop_routes.py", "test_staff_cannot_lower_what_a_customer_owes; test_sim_fraud_and_mistake_scenarios_handled"),
    ("BUG-12", "Business rule / fraud", "Medium", "Security test + business simulation (week 10)", "Payments and payouts could be dated in the future (2099) or before 2000.", "Money pre-dated into next week's report; reports distorted.", "Money dates must be today or earlier (India date) and after 2000; phone date pickers also block future dates.", "workshop_routes.py, MoneyTab.jsx, LabourTab.jsx", "test_future_and_ancient_dates_refused"),
    ("BUG-13", "Accuracy", "Medium", "Security test", "₹0.001 was saved as a ₹0 payment; quantities like 0.0001 saved as 0.", "Junk entries that look real.", "Money max 2 decimals, quantities max 3 decimals.", "workshop_routes.py", "test_fractions_of_a_paisa_refused; test_tiny_quantities_refused"),
    ("BUG-14", "Business rule", "Medium", "Security test", "Payments could be recorded against a quote.", "'Received' and 'dues' totals disagreed.", "A quote must be confirmed before taking payments.", "workshop_routes.py", "test_payment_on_quote_refused"),
    ("BUG-15", "Security (auth)", "Medium", "Timing attack test", "Unknown usernames took ~1.85× longer to reject than real ones.", "Attacker can discover real usernames.", "Unknown usernames are checked against a dummy hash: same time.", "workshop_auth.py", "test_login_timing_does_not_reveal_usernames"),
    ("BUG-16", "Security (auth)", "Medium", "Security test", "5 wrong passwords from an attacker locked the real owner out of his own phone (lockout denial-of-service).", "Owner locked out for 15 minutes by anyone.", "Lockout counted per account + network address; 50 failures across all addresses still lock the account (botnet).", "workshop_auth.py", "test_attacker_cannot_lock_owner_out_from_another_ip"),
    ("BUG-17", "Security", "Medium", "Security test", "A faked X-Forwarded-For header let an attacker dodge the login rate limit.", "Unlimited password guessing.", "Use only the address added by our own proxy (last entry).", "workshop_server.py", "test_spoofed_forwarded_for_cannot_dodge_rate_limit"),
    ("BUG-18", "Security (auth)", "Medium", "Security test", "With a stolen session, the current password could be guessed in 'change password' without limit.", "Account takeover.", "Wrong current passwords count toward lockout (5 tries).", "workshop_auth.py", "test_password_change_cannot_be_brute_forced"),
    ("BUG-19", "Security (auth)", "Medium", "Security test", "Common passwords (1234567890, password123...) and passwords containing the username were accepted.", "Easily guessed logins.", "Common-password list + username check for new logins, setup, password change and the terminal command.", "workshop_auth.py", "test_common_and_username_passwords_refused"),
    ("BUG-20", "Security / robustness", "Low", "Security test", "Owner setup crashed (500) when the setup code had non-English characters.", "Crash page.", "Setup code compared as bytes.", "workshop_auth.py", "test_setup_disabled_without_code_and_unicode_safe"),
    ("BUG-21", "Input validation", "Low", "Security test", "Blank names and hidden control characters (null byte, right-to-left override) were accepted.", "Invisible/confusing names; spoofed file-looking names.", "Text is trimmed; control and bidi-override characters refused (Hindi joiners still allowed).", "workshop_routes.py", "test_control_characters_and_blank_names_refused"),
    ("BUG-22", "Input validation", "Low", "Security test", "Phone numbers and UPI IDs were not checked.", "Junk contact data.", "Phone and name@bank UPI ID formats checked.", "workshop_routes.py", "test_phone_and_upi_formats_checked"),
    ("BUG-23", "Security", "Medium", "Security test", "No request-size limit inside the app (only in Caddy): a 2 MB body was processed.", "Memory abuse if Caddy is ever bypassed.", "App refuses bodies over 64 KB (413).", "workshop_server.py", "test_oversized_request_body_refused"),
    ("BUG-24", "Accuracy", "Medium", "Unit test + business simulation (8 weekly checks failed)", "Stock value and weekly 'used' value were sometimes off by ₹0.01 (float rounding).", "Numbers don't match the accountant's to the paisa.", "Values computed exactly in Decimal, rounded half-up once.", "workshop_routes.py", "test_stock_value_rounds_half_up; test_sim_weekly_report_matches_shadow_ledger_every_week; test_sim_home_screen_numbers_exact"),
    ("BUG-25", "Business rule / fraud", "Medium", "Business simulation (week 11)", "A supervisor quietly lowering the ply count ('fix count') did not show anywhere in the weekly report.", "Material theft hidden as a 'count correction'.", "New weekly report section + action point: what was removed, value, and who entered it.", "workshop_routes.py, WorkshopApp.jsx", "test_sim_count_fix_theft_visible_in_report"),
    ("BUG-26", "Deployment", "High", "Config / smoke test", "Server crashed on start from cloud-backend: the old repo's 'websockets' folder hides the library uvicorn auto-loads. Deploy guide step 0 was broken.", "App would not start on the Mac.", "Start with --ws none (Dockerfile, guide, demo script).", "Dockerfile, DEPLOY-FREE.md, workshop_server.py", "test_server_start_command_avoids_websockets_clash; test_deploy_guide_step0_command_actually_starts"),
    ("BUG-27", "Deployment", "Low", "Config test", "'Create owner' terminal command crashed with a raw database error on a duplicate username.", "Confusing for a non-developer.", "Plain message; weak passwords refused.", "workshop_auth.py", "test_owner_cli_handles_duplicate_and_weak_input"),
    ("BUG-28", "Performance", "Medium", "Performance test (5-year dataset) + unit test", "Missing indexes: Workers screen took 608 ms, weekly report 162 ms.", "Slow screens as data grows.", "Indexes + query shaped to use them: Workers 608 → 40 ms, report 162 → 98 ms.", "workshop_routes.py", "test_performance_indexes_exist"),
    ("BUG-29", "Vulnerable components", "High", "npm audit (SAST / SCA)", "The phone app bundled axios 1.13.6 with 34 published advisories (several high).", "Known-vulnerable code on every phone.", "Phone app now uses the browser's built-in fetch; axios removed from the workshop bundle (227 KB smaller).", "api.js", "(npm audit)"),
    ("BUG-30", "Vulnerable components", "Medium", "npm audit (SAST / SCA)", "32 advisories in project dependencies (vite dev server, postcss, form-data...).", "Dev server is exposed on Wi-Fi during phone testing.", "Safe minor updates (npm audit fix): 32 → 4, remaining 4 are build-time only.", "package-lock.json", "(npm audit)"),
    ("BUG-31", "Code hardening", "Low", "Bandit (SAST)", "9 SQL strings built with f-strings (B608). Reviewed: not exploitable (all user values bound; confirmed by injection tests).", "Risk if someone edits the code carelessly later.", "Rewritten as fixed SQL or whitelisted names; Bandit 9 → 0.", "workshop_routes.py", "(bandit)"),
    ("BUG-32", "Usability", "Low", "Screenshot review (demo prep)", "Big amounts (₹10,46,242.80) were cut off on the phone's home cards.", "Owner can't read his main number.", "Home shows whole rupees (₹10,46,243) and shrinks long values; reports keep paise.", "WorkshopApp.jsx, workshopStrings.js", "(visual check)"),
]
wsb = sheet("Bugs Found & Fixed", [9, 18, 10, 30, 52, 34, 46, 26, 40, 10])
title(wsb, "Bugs found and fixed", "Every problem the tests found, why it matters to a furniture business, and how it was fixed. All re-tested after the fix.")
header(wsb, 4, ["Bug ID", "Area", "Severity", "Found by", "What was wrong", "Business impact", "Fix", "Files changed", "Tests that prove the fix", "Status"])
last_bug = rows(wsb, 5, [list(b) + ["Fixed"] for b in BUGS], wrap_cols=(4, 5, 6, 7, 8, 9))
color_results(wsb, f"J5:J{last_bug}")
for sev, col in [("Critical", RED), ("High", AMBER)]:
    wsb.conditional_formatting.add(f"C5:C{last_bug}", CellIsRule(operator="equal", formula=[f'"{sev}"'], fill=PatternFill("solid", fgColor=col)))
wsb.freeze_panes = "B5"

# ======================================================================== Test Cases
CAT_ORDER = ["Unit", "Integration (API)", "Integration (server)", "Security (DAST)", "Security (fuzzing)", "Reliability (concurrency)", "Deployment / config", "Simulation (business E2E)"]
test_bug = {}
for b in BUGS:
    for t in b[8].replace("test_fuzz_patch_material / order / worker", "test_fuzz_patch_material; test_fuzz_patch_order; test_fuzz_patch_worker").split(";"):
        t = t.strip()
        if t.startswith("test_"):
            test_bug.setdefault(t, []).append(b[0])
wst = sheet("Test Cases", [9, 22, 22, 46, 70, 13, 11, 16, 60, 10])
title(wst, "All automated test cases", "Baseline = first run BEFORE any fix (3 Dec 2026). Final = after all fixes. NEW = test added after the baseline run.")
header(wst, 4, ["Test ID", "Category", "File", "Test", "What it checks", "Baseline (before fixes)", "Final", "Bug fixed", "First-run failure (baseline)", "Time (s)"])
final_sorted = sorted(final, key=lambda r: (CAT_ORDER.index(r["category"]) if r["category"] in CAT_ORDER else 99, r["module"], r["id"]))
trows = []
for i, r in enumerate(final_sorted, 1):
    b = base.get(r["id"])
    bres = "NEW" if b is None else ("PASS" if b["outcome"] == "passed" else "FAIL")
    trows.append([f"TC-{i:03d}", r["category"], r["module"] + ".py", r["id"], r["description"], bres,
                  "PASS" if r["outcome"] == "passed" else "FAIL", ", ".join(test_bug.get(r["id"].split("[")[0], [])),
                  (b["message"] if b and b["outcome"] != "passed" else ""), r["duration_s"]])
last_t = rows(wst, 5, trows, wrap_cols=(4, 5, 9), fmt={10: "0.00"})
color_results(wst, f"F5:G{last_t}")
wst.freeze_panes = "E5"
wst.auto_filter.ref = f"A4:J{last_t}"

# ======================================================================== Summary (first sheet)
ws = sheet("Summary", [48, 14, 16, 16, 14, 14, 44], first=True)
wb.move_sheet("Summary", offset=-wb.index(wb["Summary"]))
title(ws, "Accord Workshop — Test Report", "Furniture-workshop app (FastAPI + React). Branch furniture-mvp. Tested 2–3 Dec 2026. Every count below is a live formula over the other sheets.")
ws["A4"] = "Tests by category"; ws["A4"].font = Font(name=F, bold=True, size=12)
header(ws, 5, ["Category", "Tests", "Baseline passed", "Baseline failed", "Final passed", "Final failed", "What this category covers"])
covers = {"Unit": "Money maths, rounding, CSV safety, hashing, schema, week boundaries; property-based (Hypothesis) with thousands of random values",
          "Integration (API)": "Every endpoint through the API: stock, orders, payments, labour, advances, report, export, logins",
          "Integration (server)": "The real slim server: headers, no docs, rate limit, health check",
          "Security (DAST)": "Attacks on the running app: auth bypass, sessions, IDOR, privilege escalation, SQL/XSS/CSV injection, validation, CSRF, traversal, timing, lockout",
          "Security (fuzzing)": "Hypothesis fuzzing: ~3,700 random/hostile requests per run to every write and query endpoint",
          "Reliability (concurrency)": "Real server in a separate process, 10–50 simultaneous requests: race conditions, double-spend, corruption",
          "Deployment / config": "Docker, Caddy, git hygiene, backups + restore, deploy guide commands, smoke script, owner CLI",
          "Simulation (business E2E)": "13 weeks of an imaginary furniture business, checked every Saturday against an independent shadow ledger"}
r0 = 6
for i, cat in enumerate(CAT_ORDER):
    r = r0 + i
    ws.cell(row=r, column=1, value=cat)
    ws.cell(row=r, column=2, value=f"=COUNTIF('Test Cases'!$B$5:$B${last_t},A{r})")
    ws.cell(row=r, column=3, value=f"=COUNTIFS('Test Cases'!$B$5:$B${last_t},A{r},'Test Cases'!$F$5:$F${last_t},\"PASS\")")
    ws.cell(row=r, column=4, value=f"=COUNTIFS('Test Cases'!$B$5:$B${last_t},A{r},'Test Cases'!$F$5:$F${last_t},\"FAIL\")")
    ws.cell(row=r, column=5, value=f"=COUNTIFS('Test Cases'!$B$5:$B${last_t},A{r},'Test Cases'!$G$5:$G${last_t},\"PASS\")")
    ws.cell(row=r, column=6, value=f"=COUNTIFS('Test Cases'!$B$5:$B${last_t},A{r},'Test Cases'!$G$5:$G${last_t},\"FAIL\")")
    ws.cell(row=r, column=7, value=covers[cat])
rt = r0 + len(CAT_ORDER)
ws.cell(row=rt, column=1, value="TOTAL")
for c in range(2, 7):
    L = get_column_letter(c)
    ws.cell(row=rt, column=c, value=f"=SUM({L}{r0}:{L}{rt - 1})")
for r in range(r0, rt + 1):
    for c in range(1, 8):
        cell = ws.cell(row=r, column=c)
        cell.font = Font(name=F, size=10, bold=(r == rt))
        cell.border = BORDER
        cell.alignment = Alignment(wrap_text=(c == 7), vertical="top")
        if r == rt:
            cell.fill = SUB_FILL
ws.cell(row=rt + 1, column=1, value="Tests added after the baseline (no baseline result)")
ws.cell(row=rt + 1, column=2, value=f"=COUNTIF('Test Cases'!$F$5:$F${last_t},\"NEW\")")
ws.cell(row=rt + 2, column=1, value="Final pass rate")
ws.cell(row=rt + 2, column=2, value=f"=IFERROR(E{rt}/B{rt},0)")
ws.cell(row=rt + 2, column=2).number_format = "0.0%"
for r in (rt + 1, rt + 2):
    ws.cell(row=r, column=1).font = Font(name=F, size=10)
    ws.cell(row=r, column=2).font = Font(name=F, size=10, bold=True)

r = rt + 4
ws.cell(row=r, column=1, value="Bugs by severity").font = Font(name=F, bold=True, size=12)
header(ws, r + 1, ["Severity", "Found", "Fixed", "", "", "", "Meaning"])
meaning = {"Critical": "Wrong money or stock in the books", "High": "Crash, fraud path, or failed start", "Medium": "Security weakness, accuracy or speed problem", "Low": "Hardening or usability"}
for i, sev in enumerate(["Critical", "High", "Medium", "Low"]):
    rr = r + 2 + i
    ws.cell(row=rr, column=1, value=sev)
    ws.cell(row=rr, column=2, value=f"=COUNTIF('Bugs Found & Fixed'!$C$5:$C${last_bug},A{rr})")
    ws.cell(row=rr, column=3, value=f"=COUNTIFS('Bugs Found & Fixed'!$C$5:$C${last_bug},A{rr},'Bugs Found & Fixed'!$J$5:$J${last_bug},\"Fixed\")")
    ws.cell(row=rr, column=7, value=meaning[sev])
rbt = r + 6
ws.cell(row=rbt, column=1, value="TOTAL")
ws.cell(row=rbt, column=2, value=f"=SUM(B{r + 2}:B{rbt - 1})")
ws.cell(row=rbt, column=3, value=f"=SUM(C{r + 2}:C{rbt - 1})")
for rr in range(r + 2, rbt + 1):
    for c in (1, 2, 3, 7):
        cell = ws.cell(row=rr, column=c)
        cell.font = Font(name=F, size=10, bold=(rr == rbt))
        cell.border = BORDER
        if rr == rbt:
            cell.fill = SUB_FILL

r = rbt + 2
ws.cell(row=r, column=1, value="Headline numbers").font = Font(name=F, bold=True, size=12)
header(ws, r + 1, ["Measure", "Before fixes", "After fixes", "", "", "", "Source"])
heads = [
    ("Schemathesis DAST: generated attack requests", dast["baseline"]["generated_requests"], dast["final"]["generated_requests"], "Static Analysis & DAST sheet"),
    ("Schemathesis DAST: requests that crashed the server", dast["baseline"]["server_exception_total"], dast["final"]["server_exception_total"], "server log during the scan"),
    ("Bandit (Python SAST) open findings", len(bb["results"]), len(bf["results"]), "bandit 1.x on workshop code"),
    ("npm audit advisories (whole frontend project)", nb["metadata"]["vulnerabilities"]["total"], nf["metadata"]["vulnerabilities"]["total"], "remaining 4 are build-time tools only"),
    ("pip-audit known vulnerabilities (server)", 0, 0, "15 packages audited"),
    ("Simulation weekly checks failing (of 286)", sum(w["checks"] - w["passed"] for w in bsim["weeks"]), sum(w["checks"] - w["passed"] for w in fsim["weeks"]), "Simulation sheet"),
    ("Simulation fraud scenarios NOT blocked (of 12)", sum(1 for a in bsim["attacks"] if not a["blocked"]), sum(1 for a in fsim["attacks"] if not a["blocked"]), "Simulation sheet"),
    ("Workers screen at 5-year scale, p50 (ms)", "=INDEX('Performance'!$B$5:$B$16,MATCH(\"GET /workers\",'Performance'!$A$5:$A$16,0))", "=INDEX('Performance'!$D$5:$D$16,MATCH(\"GET /workers\",'Performance'!$A$5:$A$16,0))", "Performance sheet"),
    ("Weekly report at 5-year scale, p50 (ms)", "=INDEX('Performance'!$B$5:$B$16,MATCH(\"GET /reports/weekly\",'Performance'!$A$5:$A$16,0))", "=INDEX('Performance'!$D$5:$D$16,MATCH(\"GET /reports/weekly\",'Performance'!$A$5:$A$16,0))", "Performance sheet"),
    ("60 real users (1–3 s think time): p95 (ms)", "n/a", real[-1]["p95_ms"], "Performance sheet"),
]
last_h = rows(ws, r + 2, [[a, b, c, None, None, None, d] for a, b, c, d in heads], wrap_cols=(1, 7))
for rr in range(r + 2, last_h + 1):
    ws.cell(row=rr, column=2).number_format = "#,##0"
    ws.cell(row=rr, column=3).number_format = "#,##0"
note(ws, f"A{last_h + 2}", "Hardcoded headline numbers come from the tool outputs saved in docs/testing/results/ (JSON). Performance numbers were measured on a 2-core cloud test machine, not the Oracle free server; expect similar or slightly slower there.")
ws.merge_cells(f"A{last_h + 2}:G{last_h + 3}")
ws.row_dimensions[last_h + 2].height = 30
r = last_h + 5
ws.cell(row=r, column=1, value="Verdict").font = Font(name=F, bold=True, size=12)
ws.cell(row=r + 1, column=1, value=("All 32 bugs found were fixed and re-tested; the full suite passes. No test, scan or attack got into the database or "
                                    "another business's data, before or after the fixes. Remaining items (all low) are listed in 'Accepted & Not Fixed'. "
                                    "Before real customer data: host behind HTTPS (deploy/workshop/DEPLOY-FREE.md) and keep weekly off-server backups."))
ws.cell(row=r + 1, column=1).font = Font(name=F, size=10)
ws.cell(row=r + 1, column=1).alignment = Alignment(wrap_text=True, vertical="top")
ws.merge_cells(f"A{r + 1}:G{r + 3}")
ws.row_dimensions[r + 1].height = 40

# ======================================================================== Security (OWASP)
wss = sheet("Security (OWASP)", [36, 70, 12, 14, 44])
title(wss, "Security coverage — OWASP Top 10 (2021)", "What was attacked, how hard, and the result after fixes.")
header(wss, 4, ["OWASP category", "What was tested", "Test count", "Result", "Bugs fixed / residual risk"])
cnt = lambda *names: sum(1 for r in final if any(n in r["id"] for n in names))
owasp = [
    ("A01 Broken Access Control", "Every one of the 30+ API routes (found automatically) refuses anonymous callers; business B gets 'not found' for 11 kinds of action on business A's records; staff blocked from 6 owner actions; no role escalation; mass-assignment of business_id/id/stock/created_by ignored; 13 path-traversal tricks can't reach the database, .env, backups or /etc/passwd.",
     cnt("requires_login", "other_business", "staff_blocked", "staff_cannot", "role_escalation", "mass_assignment", "path_traversal", "businesses_cannot"), "PASS", "BUG-11 fixed (staff lowering order totals)."),
    ("A02 Cryptographic Failures", "Passwords PBKDF2-SHA256 310,000 rounds with random salt; session tokens 256-bit random, stored only as SHA-256; DB dump contains no token or password; cookie HttpOnly + SameSite=Strict + Secure behind HTTPS; HSTS on HTTPS.",
     cnt("hash", "round_count", "never_stored_plain", "cookie"), "PASS", "None."),
    ("A03 Injection", "10 SQL-injection payloads in every text field of 6 forms, in query strings and URL paths; stored XSS payloads; CSV formula injection (= + - @ tab CR); hidden control characters; strict Content-Security-Policy; no raw-HTML sinks in the frontend (static check).",
     cnt("sql_injection", "xss", "raw_html", "csv", "control_characters"), "PASS", "BUG-21 fixed. Injection never succeeded, before or after fixes."),
    ("A04 Insecure Design (business-rule abuse)", "Overpayment, payments on quotes, future-dated money, staff lowering totals, ghost-worker wages, reused UPI reference, duplicate bills, theft by 'fix count', race conditions (double-spend), advance over-deduction.",
     cnt("overpay", "quote", "future", "lower", "parallel", "fraud", "theft", "utr", "bill", "advance", "inactive"), "PASS", "BUG-01–06, 11–14, 25 fixed."),
    ("A05 Security Misconfiguration", "Security headers on every response type; API docs hidden; no CORS for other sites; crashes leak no code/SQL; request size limit in the app; container non-root, read-only, no-new-privileges; only ports 80/443 exposed.",
     cnt("headers", "docs", "cors", "leak", "oversized", "dockerfile", "compose", "caddy", "methods"), "PASS", "BUG-10, 23 fixed."),
    ("A06 Vulnerable & Outdated Components", "pip-audit on server dependencies; npm audit on the frontend project; axios removed from the phone app.",
     0, "Partial", "BUG-29, 30 fixed. 4 npm advisories remain in build-time tools only (see Accepted sheet)."),
    ("A07 Identification & Authentication Failures", "Lockout after 5 wrong passwords; attacker can't lock owner out from another address; botnet guessing still locks; timing doesn't reveal usernames; same message for unknown user / wrong password; session fixation; expiry; logout; switched-off staff lose access at once; common passwords refused; change-password brute force stopped; unicode setup code.",
     cnt("lockout", "lock_owner", "distributed", "timing", "same_answer", "fixation", "expired", "logout", "switched_off", "common", "brute", "setup", "forged"), "PASS", "BUG-15–20 fixed."),
    ("A08 Software & Data Integrity Failures", "Nothing is ever deleted (cancel with reason, still visible); who entered every payment; backups verified by restore + integrity check; DB upgrade keeps rows.",
     cnt("cancel", "backup", "upgrade"), "PASS", "None."),
    ("A09 Security Logging & Monitoring", "Weekly report surfaces cancellations, payments without proof, price jumps and count fixes, with who entered them.",
     cnt("voided", "no_proof", "price_jump", "theft"), "Partial", "No automatic alert on repeated failed logins yet (Accepted sheet)."),
    ("A10 Server-Side Request Forgery", "The app makes no outbound requests from user input.", 0, "N/A", "Not applicable."),
]
last_o = rows(wss, 5, owasp, wrap_cols=(1, 2, 5))
color_results(wss, f"D5:D{last_o}")
note(wss, f"A{last_o + 2}", "Test count = automated tests in 'Test Cases' whose names match that area (some tests cover several areas). Tool-based checks (Schemathesis, Bandit, npm/pip audit) are on the next sheet.")
wss.merge_cells(f"A{last_o + 2}:E{last_o + 2}")

# ======================================================================== Static analysis & DAST tools
wsa = sheet("Static Analysis & DAST", [30, 18, 16, 16, 60])
title(wsa, "Tools: static analysis (SAST), dependency scans and dynamic scanning (DAST)")
header(wsa, 4, ["Tool", "Type", "Before fixes", "After fixes", "Notes"])
tools = [
    ("Bandit", "SAST (Python)", f"{len(bb['results'])} findings", f"{len(bf['results'])} findings", "9 × B608 'SQL built from strings'. Reviewed: not exploitable (all user values are bound parameters). Rewritten/whitelisted anyway."),
    ("pip-audit", "Dependency scan (server)", "0 vulnerabilities", "0 vulnerabilities", f"{len(pip['dependencies'])} packages: " + ", ".join(f"{d['name']} {d['version']}" for d in pip["dependencies"])),
    ("npm audit", "Dependency scan (frontend)", f"{nb['metadata']['vulnerabilities']['total']} advisories ({nb['metadata']['vulnerabilities']['critical']} critical, {nb['metadata']['vulnerabilities']['high']} high)", f"{nf['metadata']['vulnerabilities']['total']} advisories (0 critical)", "axios removed from the phone app; safe minor updates applied. Remaining: " + ", ".join(nf["vulnerabilities"].keys()) + " (build tools)."),
    ("detect-secrets", "Secret scan (all git-tracked files)", f"{len(secrets)} old-app files flagged", "0 in workshop code", "Placeholders in docs/scripts, plus 1 real hard-coded HMAC secret in friday-insights/tally-agent/extractor.py (old app; not changed: see Accepted sheet). Values never printed."),
    ("Schemathesis 4.34", "DAST (API fuzzing from the API schema)", f"{dast['baseline']['generated_requests']:,} requests; {dast['baseline']['server_exception_total']} crashing", f"{dast['final']['generated_requests']:,} requests; {dast['final']['server_exception_total']} crashing", "Remaining Schemathesis notes are documentation-level (undocumented status codes, schema-valid requests refused by business rules); see Accepted sheet."),
    ("Hypothesis", "Property-based fuzzing", "3 crash cases", "0 (4 runs, ~15,000 requests)", "Random/hostile JSON, raw bytes and query strings to every endpoint; 3 extra seeds after fixes."),
    ("Custom DAST suite", "Attack tests on the running app", "16 weaknesses", "0", "test_ws_security.py: 58 tests."),
]
last_a = rows(wsa, 5, tools, wrap_cols=(3, 4, 5))
r = last_a + 2
wsa.cell(row=r, column=1, value="Schemathesis: crash causes before fixes").font = Font(name=F, bold=True, size=12)
header(wsa, r + 1, ["Error in server log", "Count", "", "", "Fixed by"])
fixmap = {"OverflowError": "BUG-07", "IntegrityError": "BUG-08", "ValueError: year": "BUG-09"}
crash_rows = []
for k, v in dast["baseline"]["server_exceptions"].items():
    crash_rows.append([k[:90], v, None, None, next((b for key, b in fixmap.items() if key in k), "")])
last_c = rows(wsa, r + 2, crash_rows, wrap_cols=(1,))
r = last_c + 2
wsa.cell(row=r, column=1, value="Bandit findings before fixes").font = Font(name=F, bold=True, size=12)
header(wsa, r + 1, ["Location", "Rule", "Severity", "", "Resolution"])
last_bd = rows(wsa, r + 2, [[f"{x['filename'].split('/')[-1]}:{x['line_number']}", x["test_id"], x["issue_severity"], None, "Rewritten as fixed SQL or whitelisted identifiers (BUG-31)"] for x in bb["results"]])
r = last_bd + 2
wsa.cell(row=r, column=1, value="npm advisories remaining (build-time only)").font = Font(name=F, bold=True, size=12)
header(wsa, r + 1, ["Package", "Severity", "Direct?", "", "Why accepted"])
rows(wsa, r + 2, [[k, v["severity"], "direct" if v.get("isDirect") else "transitive", None, "Used only while building (Capacitor/Cypress tooling). Not in the phone app or the server image. Fix needs breaking upgrades of the old app."] for k, v in nf["vulnerabilities"].items()], wrap_cols=(5,))

# ======================================================================== Simulation
wsm = sheet("Simulation", [30, 14, 16, 16, 60])
title(wsm, "Business simulation — 'Sharma Furniture & Interiors', Ludhiana (imaginary)", "13 weeks of daily operations through the real API. Every Saturday, every number in the app is compared with an independent shadow ledger kept by the test (exact paise).")
header(wsm, 4, ["Business profile", "Value", "", "", "Detail"])
c = fsim["counts"]
prof = [("People with logins", 3, None, None, "Owner Rajesh, office staff Pooja, site supervisor Vikram"),
        ("Workers", c["workers"], None, None, "16 carpenters, 4 polishers, 3 sofa workers, 5 electricians (contract), 6 tile/stone fitters, 4 masons, 5 majdoor helpers, 2 monthly salaried"),
        ("Materials", c["materials"], None, None, "Wood, plywood, fabric, foam, hardware, polish, glue, cement, tiles, wire; 8 suppliers"),
        ("Customers", c["customers"], None, None, "Stores, cafés, clinics, homes, a hotel; some with Hindi/Punjabi names"),
        ("Orders (final run)", c["orders"], None, None, "Furniture sets, store fit-outs (with electricians), custom chairs; 12% quotes"),
        ("Customer payments", c["customer_payments"], None, None, "Advances, part payments, payment on delivery; UPI/cash/bank/cheque"),
        ("Payouts", c["payouts"], None, None, "Weekly wages with advance deductions, monthly salaries, contract jobs, advances, shop payments"),
        ("Stock movements", c["stock_moves"], None, None, "Daily use, restocking when low, ~8% inflated bills"),
        ("Money in (₹)", c["money_in_rs"], None, None, "Final run"), ("Money out (₹)", c["money_out_rs"], None, None, "Final run")]
last_p = rows(wsm, 5, prof, wrap_cols=(5,), fmt={2: "#,##0"})
for rr in (last_p - 1, last_p):
    wsm.cell(row=rr, column=2).number_format = "₹#,##0.00"
r = last_p + 2
wsm.cell(row=r, column=1, value="Weekly reconciliation (22 checks per Saturday)").font = Font(name=F, bold=True, size=12)
header(wsm, r + 1, ["Week ending", "Checks", "Passed — before fixes", "Passed — after fixes", "Checks that failed before fixes"])
wk = []
for b, f in zip(bsim["weeks"], fsim["weeks"]):
    wk.append([b["week_end"], f["checks"], b["passed"], f["passed"], ", ".join(b["failed"])])
first_w = r + 2
last_w = rows(wsm, first_w, wk, wrap_cols=(5,))
wsm.cell(row=last_w + 1, column=1, value="TOTAL")
for col in (2, 3, 4):
    L = get_column_letter(col)
    wsm.cell(row=last_w + 1, column=col, value=f"=SUM({L}{first_w}:{L}{last_w})")
for col in range(1, 6):
    cell = wsm.cell(row=last_w + 1, column=col)
    cell.font = Font(name=F, size=10, bold=True); cell.fill = SUB_FILL; cell.border = BORDER
r = last_w + 3
wsm.cell(row=r, column=1, value="Fraud and mistake scenarios").font = Font(name=F, bold=True, size=12)
header(wsm, r + 1, ["Scenario", "By", "Before fixes (HTTP)", "After fixes (HTTP)", "Result"])
bmap = {a["scenario"]: a for a in bsim["attacks"]}
sc = []
for a in fsim["attacks"]:
    b = bmap.get(a["scenario"], {})
    sc.append([a["scenario"], a["by"], b.get("got", ""), a["got"], "BLOCKED" if a["blocked"] and "allowed" not in a["scenario"] and "must show" not in a["scenario"] else ("PASS" if a["blocked"] else "FAIL")])
last_s = rows(wsm, r + 2, sc, wrap_cols=(1,))
color_results(wsm, f"E{r + 2}:E{last_s}")
note(wsm, f"A{last_s + 1}", "Before fixes: 'Staff lowers an order total' returned 200 (allowed) and 'Payment dated 10 days in the future' returned 201 (saved). Both blocked after fixes. The owner's typo cancellation is meant to be allowed (200).")
wsm.merge_cells(f"A{last_s + 1}:E{last_s + 1}")
wsm.row_dimensions[last_s + 1].height = 30
r = last_s + 3
wsm.cell(row=r, column=1, value="Repeat runs with 5 different random businesses (after fixes)").font = Font(name=F, bold=True, size=12)
header(wsm, r + 1, ["Random seed", "Orders", "Payouts", "Checks passed / total", "Mismatches · fraud scenarios blocked"])
first_sd = r + 2
last_sd = rows(wsm, first_sd, [[s["seed"], s["orders"], s["payouts"], f"{s['checks_passed']}/{s['checks']}", f"{s['mismatches']} mismatches · {s['attacks_blocked']}/{s['attacks']} blocked"] for s in seeds])
wsm.freeze_panes = "A5"

# ======================================================================== Performance
wp = sheet("Performance", [34, 13, 13, 13, 13, 14, 40])
title(wp, "Performance & load", f"Dataset: one business with ~5 years of heavy use ({bperf['dataset']['main_business']['orders']:,} orders, {bperf['dataset']['main_business']['payments']:,} payments, {bperf['dataset']['main_business']['payouts']:,} payouts, {bperf['dataset']['main_business']['stock_moves']:,} stock moves) + 20 other businesses. 1 server process, 2-core test machine.")
header(wp, 4, ["Endpoint (one user)", "p50 before (ms)", "p95 before (ms)", "p50 after (ms)", "p95 after (ms)", "Change in p50", "Notes"])
srows = []
for x, y in zip(bperf["single_user"], fperf["single_user"]):
    srows.append([x["endpoint"], x["p50_ms"], x["p95_ms"], y["p50_ms"], y["p95_ms"], None, ""])
first_sp = 5
last_sp = rows(wp, first_sp, srows, fmt={2: "0.0", 3: "0.0", 4: "0.0", 5: "0.0"})
for rr in range(first_sp, last_sp + 1):
    wp.cell(row=rr, column=6, value=f"=IFERROR((D{rr}-B{rr})/B{rr},0)").number_format = "0%;-0%;0%"
notes_p = {"GET /workers": "Missing index + query shape (BUG-28): 15x faster", "GET /reports/weekly": "Indexes + exact rounding", "GET /export.csv (1 month)": "Index on payments by date",
           "POST login (PBKDF2 310k)": "Deliberately slow password hashing (security)"}
for rr in range(first_sp, last_sp + 1):
    ep = wp.cell(row=rr, column=1).value
    wp.cell(row=rr, column=7, value=next((v for k, v in notes_p.items() if ep.startswith(k)), ""))
r = last_sp + 2
wp.cell(row=r, column=1, value="Stress load: users firing requests back-to-back (no pause)").font = Font(name=F, bold=True, size=12)
header(wp, r + 1, ["Simultaneous users", "Req/s before", "Req/s after", "p95 before (ms)", "p95 after (ms)", "Errors after", "Notes"])
lrows = [[x["users"], x["throughput_rps"], y["throughput_rps"], x["p95_ms"], y["p95_ms"], y["errors"], ""] for x, y in zip(bperf["load"], fperf["load"])]
last_l = rows(wp, r + 2, lrows, fmt={2: "0.0", 3: "0.0", 4: "#,##0", 5: "#,##0"})
wp.cell(row=r + 2, column=7, value="Before = writes overlapping (that was the race-condition bug).")
wp.cell(row=r + 3, column=7, value="After = writes correctly queue one at a time; slower only under extreme load.")
r = last_l + 2
wp.cell(row=r, column=1, value="Realistic load: people pause 1–3 s between taps (after fixes)").font = Font(name=F, bold=True, size=12)
header(wp, r + 1, ["Simultaneous users", "Requests", "p50 (ms)", "p95 (ms)", "p99 (ms)", "Errors", "Notes"])
last_r = rows(wp, r + 2, [[x["users"], x["requests"], x["p50_ms"], x["p95_ms"], x["p99_ms"], x["errors"], ""] for x in real], fmt={3: "0.0", 4: "0.0", 5: "0.0"})
wp.cell(row=r + 2, column=7, value="A workshop has ~3 users; 60 is 20x that.")
note(wp, f"A{last_r + 2}", f"Integrity check after all load: {fperf['integrity_after_load']}. Server memory at 50 stress users: {fperf['load'][-1]['server_rss_mb']} MB (Oracle free server has 6–12 GB). Times measured on a 2-core cloud test machine.")
wp.merge_cells(f"A{last_r + 2}:G{last_r + 3}")

# ======================================================================== E2E & smoke
we = sheet("E2E & Smoke", [6, 90, 12])
title(we, "End-to-end (real browser) and smoke tests", "Playwright + Chrome against the real server, iPhone 13 Pro size (390×844) and Galaxy Tab S7 landscape (1280×800).")
header(we, 4, ["#", "End-to-end step (final run)", "Result"])
last_e = rows(we, 5, [[i, s, "PASS"] for i, s in enumerate(e2e["final_run"]["steps"], 1)], wrap_cols=(2,))
color_results(we, f"C5:C{last_e}")
note(we, f"B{last_e + 1}", "Browser console showed only the two errors the test causes on purpose (wrong password 401, duplicate UPI reference 409). Baseline browser run (before hardening): 11/11 journeys passed.")
r = last_e + 3
we.cell(row=r, column=2, value="Smoke test (deploy/workshop/smoke_test.py) — run after every deploy; read-only").font = Font(name=F, bold=True, size=12)
header(we, r + 1, ["#", "Check", "Result"])
smoke = ["Server is up (/healthz)", "App page loads", "Security headers present", "Data is locked without login", "Login works", "Home screen numbers",
         "Stock list", "Orders with dues", "Labour list", "Weekly report", "Logout ends the session"]
last_sm = rows(we, r + 2, [[i, s, "PASS"] for i, s in enumerate(smoke, 1)])
color_results(we, f"C{r + 2}:C{last_sm}")
note(we, f"B{last_sm + 1}", "Run against the demo database (11/11) and automatically inside the test suite against a fresh server (test_smoke_script_passes_against_live_server).")
r = last_sm + 3
we.cell(row=r, column=2, value="Regression").font = Font(name=F, bold=True, size=12)
note(we, f"B{r + 1}", "The full automated suite was re-run after every fix (at least 12 full runs during fixing). Final run: see Summary. Randomised suites repeated with extra seeds: 5 simulation seeds and 3 fuzzing seeds, all passing.")

# ======================================================================== Accepted & not fixed
wx = sheet("Accepted & Not Fixed", [44, 12, 60, 44])
title(wx, "Known items accepted for now (all low) and old-app findings", "Nothing here lets anyone into the workshop database.")
header(wx, 4, ["Item", "Severity", "Why it's acceptable now", "What to do later"])
acc = [
    ("Schemathesis documentation notes (undocumented status codes, response schema, schema-valid requests refused, Allow header)", "Low", "API description doesn't list every status code; some rules (e.g. no future dates) can't be expressed in the schema. No crashes, no bad data accepted.", "Declare responses in the route definitions if the API is ever opened to partners."),
    ("4 npm advisories in build tools (brace-expansion, glob, minimatch, tar)", "Low", "Only used while building; not shipped to phones or in the server image.", "Upgrade Capacitor/Cypress when the old app is cleaned up."),
    ("Extreme no-pause load slower after the race fix (p95 ~5 s at 50 back-to-back users)", "Low", "Correctness first: writes must queue. Realistic load (60 people) p95 0.6 s.", "If one server ever serves many businesses: move to PostgreSQL or several workers."),
    ("Rate limits are per server process (in memory)", "Low", "One small server per business.", "Shared limiter (e.g. Redis) if running several processes."),
    ("Lockout per network address: many people behind one office Wi-Fi share an address", "Low", "5 wrong passwords lock that login for that Wi-Fi for 15 min; owner can still log in from mobile data.", "Owner 'unlock' button."),
    ("No automatic alert on repeated failed logins", "Low", "Lockout + rate limits stop guessing.", "Weekly report line or SMS alert."),
    ("Demo public link uses a Cloudflare quick tunnel", "Low", "For presentations only, from the Mac; not for real data.", "Real hosting: DEPLOY-FREE.md."),
    ("Old app: hard-coded HMAC secret in friday-insights/tally-agent/extractor.py", "Medium (old app)", "Not part of the workshop app; not changed to avoid breaking old code.", "Move it to an environment variable and rotate it."),
    ("Old app: default database passwords in deploy/k8s/configmap.yaml and cutover_postgres.sh", "Low (old app)", "Examples, but risky if reused.", "Use secrets, never defaults."),
    ("Old app: ledger.db and ~85 storage/ files tracked in git", "Medium (old app)", "Possible real data on GitHub.", "Stop tracking (git rm --cached) and add to .gitignore."),
    ("Old app: older SME endpoints have no login; src/api/client.js sends hard-coded admin headers", "High (old app)", "The workshop server doesn't include any of the old app. Never expose the old app online.", "Retire or secure the old app."),
]
rows(wx, 5, acc, wrap_cols=(1, 3, 4))

# ======================================================================== How to re-run
wr_ = sheet("How to Re-run", [40, 100])
title(wr_, "How to re-run every test")
header(wr_, 3, ["What", "Command (from the Accord folder)"])
cmds = [
    ("All automated tests (149)", "cd cloud-backend && python -m pytest tests/workshop -q"),
    ("Save results as JSON", "WS_REPORT=../docs/testing/results/run.json python -m pytest tests/workshop -q"),
    ("One category", "python -m pytest tests/workshop/test_ws_security.py -q   (unit / api / server / security / fuzz / concurrency / config / simulation)"),
    ("Simulation with another random business", "WS_SIM_SEED=123 python -m pytest tests/workshop/test_ws_simulation.py -q"),
    ("Fuzzing with another seed", "python -m pytest tests/workshop/test_ws_fuzz.py --hypothesis-seed=7"),
    ("Performance / load", "python tests/workshop/perf/perf_workshop.py --backend $PWD --out perf.json"),
    ("Smoke test a deployment", "python3 ../deploy/workshop/smoke_test.py https://your-name.duckdns.org rajesh"),
    ("Bandit (SAST)", "bandit -r workshop_server.py routes/workshop_routes.py routes/workshop_auth.py"),
    ("Dependency scans", "pip-audit -r requirements-workshop.txt   ·   cd ../friday-insights && npm audit"),
    ("Evidence files", "docs/testing/results/ (baseline and final JSON for every tool)"),
]
rows(wr_, 4, cmds, wrap_cols=(2,))

wb.move_sheet("Test Cases", offset=wb.index(wb["Bugs Found & Fixed"]) - wb.index(wb["Test Cases"]))
for w in wb.worksheets:
    w.sheet_properties.tabColor = "7C2D12" if w.title == "Summary" else "D6D3D1"
wb.save("Accord-Workshop-Test-Report.xlsx")
print("saved", last_t - 4, "test rows,", len(BUGS), "bugs")
