// Accord Workshop – simple app for a furniture workshop owner.
// 4 tabs: Home (6 numbers + weekly report), Stock, Money, Labour. English / Hindi. Light beige only.
import { useCallback, useEffect, useState } from "react";
import api, { errorText, setLoggedOutHandler } from "./api";
import { formatINR, formatINRWhole, makeT } from "./workshopStrings";
import { ErrorLine, Field } from "./ui";
import { btnGhost, btnPrimary, card, input, muted } from "./styles";
import StockTab from "./StockTab";
import MoneyTab from "./MoneyTab";
import LabourTab from "./LabourTab";
import SettingsView from "./SettingsView";

const LANG_KEY = "workshop_lang"; // only the language choice is stored on the phone, nothing else

function Login({ t, onLoggedIn }) {
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);

  const submit = async (e) => {
    e.preventDefault();
    setBusy(true);
    setError("");
    try {
      const r = await api.post("/auth/login", { username: username.trim().toLowerCase(), password });
      setPassword("");
      onLoggedIn(r.data.user);
    } catch (err) {
      setError(err?.response?.status === 401 ? t("loginFailed") : errorText(err, t));
    } finally {
      setBusy(false);
    }
  };

  return (
    <form onSubmit={submit} className={`${card} mx-auto mt-10 max-w-sm space-y-4`}>
      <h1 className="text-xl font-bold">{t("loginTitle")}</h1>
      <Field label={t("username")}>
        <input className={input} autoCapitalize="none" autoCorrect="off" autoComplete="username" value={username} onChange={(e) => setUsername(e.target.value)} />
      </Field>
      <Field label={t("password")}>
        <input className={input} type="password" autoComplete="current-password" value={password} onChange={(e) => setPassword(e.target.value)} />
      </Field>
      <ErrorLine text={error} />
      <button className={`${btnPrimary} w-full`} disabled={busy || !username || !password}>{t("login")}</button>
    </form>
  );
}

function Stat({ label, value, sub, tone, onClick }) {
  const color = tone === "red" ? "text-red-800" : tone === "green" ? "text-green-800" : "text-stone-900";
  return (
    <button type="button" onClick={onClick} className={`${card} text-left`} disabled={!onClick}>
      <p className="text-sm text-stone-600">{label}</p>
      <p className={`mt-1 font-bold tabular-nums ${String(value).length > 11 ? "text-xl" : "text-2xl"} ${color}`}>{value}</p>
      {sub && <p className="mt-0.5 text-sm text-stone-500">{sub}</p>}
    </button>
  );
}

function Home({ t, summary, goTo, openReport }) {
  if (!summary) return <p className={muted}>{t("loading")}</p>;
  return (
    <div className="space-y-3">
      <p className={muted}>{t("asOf", { date: summary.as_of })}</p>
      <div className="grid grid-cols-2 gap-3 lg:grid-cols-3">
        <Stat label={t("cardToCollect")} value={formatINRWhole(summary.total_due)} sub={t("cardToCollectSub", { n: summary.orders_with_dues })}
          tone={summary.total_due > 0 ? "red" : undefined} onClick={() => goTo("money")} />
        <Stat label={t("cardReceived")} value={formatINRWhole(summary.received_7d)} tone="green" onClick={() => goTo("money")} />
        <Stat label={t("cardPaidOut")} value={formatINRWhole(summary.paid_out_7d)} onClick={() => goTo("labour")} />
        <Stat label={t("cardNet")} value={formatINRWhole(summary.net_7d)} tone={summary.net_7d < 0 ? "red" : "green"} />
        <Stat label={t("cardLowStock")} value={summary.low_stock_count} tone={summary.low_stock_count > 0 ? "red" : undefined}
          sub={summary.low_stock.slice(0, 2).map((m) => m.name).join(", ")} onClick={() => goTo("stock")} />
        <Stat label={t("cardDeliveries")} value={summary.deliveries_due_7d}
          sub={summary.deliveries_overdue > 0 ? t("cardLate", { n: summary.deliveries_overdue }) : ""}
          tone={summary.deliveries_overdue > 0 ? "red" : undefined} onClick={() => goTo("money")} />
      </div>
      <button className={`${btnPrimary} w-full`} onClick={openReport}>{t("weeklyReport")}</button>
    </div>
  );
}

function Section({ title, children }) {
  return (
    <div className={`${card} break-inside-avoid`}>
      <h3 className="mb-2 font-semibold">{title}</h3>
      {children}
    </div>
  );
}

function Report({ t, user, onBack }) {
  const [month, setMonth] = useState(() => new Date().toISOString().slice(0, 7));
  const [r, setR] = useState(null);
  const [error, setError] = useState("");
  useEffect(() => { api.get("/reports/weekly").then((x) => setR(x.data)).catch((err) => setError(errorText(err, t))); }, [t]);

  const actionText = (a) => {
    const vars = { ...a };
    if (a.amount !== undefined) vars.amount = formatINR(a.amount);
    if (a.unit) vars.unit = t(`unit_${a.unit}`);
    if (a.by === "?") vars.by = "—";
    return t(`act_${a.type}`, vars);
  };
  const line = (label, value) => (
    <li key={label} className="flex justify-between py-1"><span>{label}</span><span className="font-semibold">{value}</span></li>
  );

  return (
    <div className="space-y-3">
      <div className="flex items-center justify-between gap-2 print:hidden">
        <button className={btnGhost} onClick={onBack}>← {t("back")}</button>
        <button className={btnGhost} onClick={() => window.print()}>{t("print")}</button>
      </div>
      <ErrorLine text={error} />
      {!r ? <p className={muted}>{t("loading")}</p> : (
        <>
          <div>
            <h2 className="text-xl font-bold">{t("reportTitle")}</h2>
            <p className={muted}>{t("reportPeriod", { start: r.period.start, end: r.period.end })}</p>
          </div>
          <Section title={t("rActions")}>
            {r.actions.length === 0 ? <p className={muted}>{t("nothing")}</p> : (
              <ol className="list-decimal space-y-1 pl-5 text-sm">{r.actions.map((a, i) => <li key={i}>{actionText(a)}</li>)}</ol>
            )}
          </Section>
          <div className="grid gap-3 sm:grid-cols-2">
            <Section title={t("rMoneyIn")}>
              <p className="text-2xl font-bold text-green-800">{formatINR(r.money_in.total)}</p>
              <ul className="text-sm">{Object.entries(r.money_in.by_method).map(([k, v]) => line(t(`method_${k}`), formatINR(v)))}</ul>
            </Section>
            <Section title={t("rMoneyOut")}>
              <p className="text-2xl font-bold">{formatINR(r.money_out.total)}</p>
              <ul className="text-sm">{Object.entries(r.money_out.by_purpose).map(([k, v]) => line(t(`purpose_${k}`), formatINR(v)))}</ul>
              {r.money_out.top_workers.length > 0 && (
                <>
                  <p className="mt-2 text-sm text-stone-600">{t("rTopWorkers")}</p>
                  <ul className="text-sm">{r.money_out.top_workers.map((w) => line(w.name, formatINR(w.amount)))}</ul>
                </>
              )}
            </Section>
            <Section title={t("rNet")}>
              <p className={`text-2xl font-bold ${r.net_cash < 0 ? "text-red-800" : "text-green-800"}`}>{formatINR(r.net_cash)}</p>
            </Section>
            <Section title={t("rNewOrders")}>
              <p className="text-sm">{t("rNewOrdersLine", { count: r.new_orders.count, value: formatINR(r.new_orders.value) })}</p>
            </Section>
            <Section title={t("rDues")}>
              <p className="text-sm font-semibold">{t("rDuesTotal", { amount: formatINR(r.dues.total) })}</p>
              <ul className="text-sm">{r.dues.top.map((d, i) => <li key={i} className="flex justify-between gap-2 py-1"><span>{d.customer} – {d.order}</span><span className="font-semibold">{formatINR(d.amount)}</span></li>)}</ul>
            </Section>
            <Section title={t("rDeliveries")}>
              <ul className="text-sm">{line(t("rLate"), r.deliveries.overdue)}{line(t("rNext7"), r.deliveries.next_7_days)}</ul>
            </Section>
            <Section title={t("rStock")}>
              <ul className="text-sm">{line(t("rBought"), formatINR(r.stock.bought_value))}{line(t("rUsed"), formatINR(r.stock.used_value))}</ul>
              {r.stock.low.length > 0 && (
                <>
                  <p className="mt-2 text-sm text-stone-600">{t("rLow")}</p>
                  <ul className="text-sm">{r.stock.low.map((m) => line(m.name, `${m.left} ${t(`unit_${m.unit}`)}`))}</ul>
                </>
              )}
            </Section>
            {r.price_jumps.length > 0 && (
              <Section title={t("rPriceJumps")}>
                <ul className="text-sm">{r.price_jumps.map((j, i) => (
                  <li key={i} className="flex justify-between gap-2 py-1"><span>{j.date} · {j.material}</span><span className="font-semibold text-amber-800">+{j.change_pct}% ({formatINR(j.new_price)}/{t(`unit_${j.unit}`)})</span></li>
                ))}</ul>
              </Section>
            )}
            {r.advances.total > 0 && (
              <Section title={t("rAdvances")}>
                <p className="text-sm font-semibold">{formatINR(r.advances.total)}</p>
                <ul className="text-sm">{r.advances.workers.map((w) => line(w.name, formatINR(w.amount)))}</ul>
              </Section>
            )}
            {r.stock_adjustments && r.stock_adjustments.items.some((x) => x.quantity < 0) && (
              <Section title={t("rStockLost")}>
                <p className="text-sm font-semibold text-red-800">{t("rStockLostTotal", { amount: formatINR(r.stock_adjustments.lost_value) })}</p>
                <ul className="text-sm">{r.stock_adjustments.items.filter((x) => x.quantity < 0).map((x, i) => (
                  <li key={i} className="flex justify-between gap-2 py-1">
                    <span>{x.date} · {x.material} · {x.entered_by ? t("enteredBy", { name: x.entered_by }) : ""}</span>
                    <span className="font-semibold text-red-800">{x.quantity} {t(`unit_${x.unit}`)} ({formatINR(x.value)})</span>
                  </li>
                ))}</ul>
              </Section>
            )}
            {r.voided_count > 0 && (
              <Section title={t("rVoided")}>
                <p className="text-2xl font-bold text-red-800">{r.voided_count}</p>
              </Section>
            )}
            <Section title={t("rNoProof")}>
              {r.payouts_without_proof.length === 0 ? <p className={muted}>{t("nothing")}</p> : (
                <ul className="text-sm">{r.payouts_without_proof.map((p) => (
                  <li key={p.id} className="flex justify-between py-1"><span>{p.paid_on} · {p.worker_name} · {t(`purpose_${p.purpose}`)}</span><span className="font-semibold text-red-800">{formatINR(p.amount)}</span></li>
                ))}</ul>
              )}
            </Section>
          </div>
          {user?.role === "owner" && (
            <div className={`${card} space-y-3 print:hidden`}>
              <h3 className="font-semibold">{t("exportTitle")}</h3>
              <Field label={t("exportMonth")}><input className={input} type="month" value={month} onChange={(e) => setMonth(e.target.value)} /></Field>
              {/* Same-site link: the HttpOnly login cookie goes with it; nothing is exposed in the URL but the month. */}
              <a className={`${btnPrimary} block text-center`} href={`${api.defaults.baseURL}/export.csv?month=${encodeURIComponent(month)}`} download>{t("exportBtn")}</a>
            </div>
          )}
        </>
      )}
    </div>
  );
}

export default function WorkshopApp() {
  const [lang, setLang] = useState(() => {
    try { return localStorage.getItem(LANG_KEY) === "hi" ? "hi" : "en"; } catch { return "en"; }
  });
  const [user, setUser] = useState(undefined); // undefined = checking, null = logged out
  const [tab, setTab] = useState("home");
  const [showReport, setShowReport] = useState(false);
  const [showSettings, setShowSettings] = useState(false);
  const [summary, setSummary] = useState(null);
  const t = useCallback((key, vars) => makeT(lang)(key, vars), [lang]);

  useEffect(() => {
    document.documentElement.lang = lang;
    try { localStorage.setItem(LANG_KEY, lang); } catch { /* private mode */ }
  }, [lang]);

  useEffect(() => {
    setLoggedOutHandler(() => { setUser(null); setSummary(null); });
    api.get("/auth/session").then((r) => setUser(r.data.user || null)).catch(() => setUser(null));
  }, []);

  const loadSummary = useCallback(() => {
    api.get("/summary").then((r) => setSummary(r.data)).catch(() => {});
  }, []);
  useEffect(() => { if (user) loadSummary(); }, [user, loadSummary]);

  const logout = async () => {
    try { await api.post("/auth/logout"); } catch { /* already gone */ }
    setUser(null);
    setSummary(null);
    setShowSettings(false);
    setTab("home");
  };

  const goTo = (id) => { setShowReport(false); setShowSettings(false); setTab(id); if (id === "home") loadSummary(); };
  const overlay = showSettings || showReport;
  const tabs = [["home", t("tabHome")], ["stock", t("tabStock")], ["money", t("tabMoney")], ["labour", t("tabWorkers")]];

  return (
    <div className="min-h-screen bg-[#f7f3ea] text-stone-900" style={{ paddingTop: "env(safe-area-inset-top)" }}>
      <header className="mx-auto flex max-w-3xl items-center justify-between px-4 pt-4 print:hidden">
        <h1 className="text-xl font-bold">{t("appTitle")}</h1>
        <div className="flex gap-2">
          <button className={`${btnGhost} px-3 py-2 text-sm`} onClick={() => setLang(lang === "en" ? "hi" : "en")}>{t("langToggle")}</button>
          {user && <button className={`${btnGhost} px-3 py-2 text-sm`} onClick={() => { setShowReport(false); setShowSettings(true); }}>{t("settings")}</button>}
        </div>
      </header>

      <main className="mx-auto max-w-3xl px-4 pb-32 pt-4">
        {user === undefined && <p className={muted}>{t("loading")}</p>}
        {user === null && <Login t={t} onLoggedIn={(u) => { setUser(u); setTab("home"); }} />}
        {user && showSettings && <SettingsView t={t} user={user} onBack={() => setShowSettings(false)} onLogout={logout} />}
        {user && showReport && !showSettings && <Report t={t} user={user} onBack={() => setShowReport(false)} />}
        {user && !overlay && tab === "home" && <Home t={t} summary={summary} goTo={goTo} openReport={() => setShowReport(true)} />}
        {user && !overlay && tab === "stock" && <StockTab t={t} onChanged={loadSummary} />}
        {user && !overlay && tab === "money" && <MoneyTab t={t} user={user} onChanged={loadSummary} />}
        {user && !overlay && tab === "labour" && <LabourTab t={t} user={user} onChanged={loadSummary} />}
      </main>

      {user && (
        <nav className="fixed inset-x-0 bottom-0 border-t border-stone-200 bg-white print:hidden" style={{ paddingBottom: "env(safe-area-inset-bottom)" }}>
          <div className="mx-auto grid max-w-3xl grid-cols-4">
            {tabs.map(([id, label]) => (
              <button key={id} onClick={() => goTo(id)}
                className={`py-4 text-base font-semibold ${tab === id && !overlay ? "text-amber-800" : "text-stone-500"}`}>
                {label}
              </button>
            ))}
          </div>
        </nav>
      )}
    </div>
  );
}
