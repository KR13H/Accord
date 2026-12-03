import { useCallback, useEffect, useState } from "react";
import api, { errorText } from "./api";
import { PAYOUT_METHODS, PAY_TYPES, PURPOSES, TRADES, formatINR } from "./workshopStrings";
import { ErrorLine, Field, VoidControl } from "./ui";
import { btnGhost, btnPrimary, card, input, muted, today } from "./styles";

function PayoutPanel({ t, worker, onDone, onCancel }) {
  const [f, setF] = useState({ amount: worker.pay_type === "daily" && worker.rate ? String(worker.rate) : "", purpose: "wage", method: "upi", utr: "", bill_no: "", bill_shop: "", paid_on: today(), note: "", deduct: "" });
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const set = (k) => (e) => setF({ ...f, [k]: e.target.value });

  const submit = async (e) => {
    e.preventDefault();
    const a = Number(f.amount);
    if (!a || a <= 0) return setError(t("errPositive"));
    const utr = f.utr.replace(/\s/g, "");
    if (f.method === "upi" && !/^\d{12}$/.test(utr)) return setError(t("errUtr"));
    const deduct = f.purpose === "wage" ? Number(f.deduct || 0) : 0;
    if (deduct < 0 || deduct > worker.advance_pending) return setError(t("errDeduct"));
    setBusy(true);
    try {
      await api.post("/payouts", {
        worker_id: worker.id, amount: a, purpose: f.purpose, method: f.method,
        utr: f.method === "upi" ? utr : null,
        bill_no: f.bill_no.trim() || null, bill_shop: f.bill_shop.trim() || null,
        paid_on: f.paid_on, note: f.note || null, deduct_advance: deduct,
      });
      onDone();
    } catch (err) {
      setError(errorText(err, t));
      setBusy(false);
    }
  };

  return (
    <form onSubmit={submit} className="mt-3 space-y-3 rounded-xl bg-stone-50 p-3">
      <div className="grid grid-cols-2 gap-3">
        <Field label={t("amount")}><input className={input} type="number" inputMode="decimal" step="any" min="0" value={f.amount} onChange={set("amount")} autoFocus /></Field>
        <Field label={t("purpose")}>
          <select className={input} value={f.purpose} onChange={set("purpose")}>{PURPOSES.map((p) => <option key={p} value={p}>{t(`purpose_${p}`)}</option>)}</select>
        </Field>
        <Field label={t("method")}>
          <select className={input} value={f.method} onChange={set("method")}>{PAYOUT_METHODS.map((m) => <option key={m} value={m}>{t(`method_${m}`)}</option>)}</select>
        </Field>
        <Field label={t("paidOn")}><input className={input} type="date" max={today()} value={f.paid_on} onChange={set("paid_on")} /></Field>
      </div>
      {f.purpose === "wage" && worker.advance_pending > 0 && (
        <Field label={t("deductAdvance")} hint={t("deductHint", { amount: formatINR(worker.advance_pending) })}>
          <input className={input} type="number" inputMode="decimal" step="any" min="0" max={worker.advance_pending} value={f.deduct} onChange={set("deduct")} />
        </Field>
      )}
      {f.method === "upi" && (
        <Field label={t("utr")} hint={t("utrHelp")}>
          <input className={input} inputMode="numeric" maxLength={14} value={f.utr} onChange={set("utr")} placeholder="412345678901" />
        </Field>
      )}
      {(f.purpose === "material" || f.method === "cash") && (
        <div className="grid grid-cols-2 gap-3">
          <Field label={t("billNo")}><input className={input} value={f.bill_no} onChange={set("bill_no")} /></Field>
          <Field label={t("billShop")}><input className={input} value={f.bill_shop} onChange={set("bill_shop")} /></Field>
        </div>
      )}
      <Field label={t("moveNote")}><input className={input} value={f.note} onChange={set("note")} /></Field>
      <ErrorLine text={error} />
      <div className="flex gap-2">
        <button className={btnPrimary} disabled={busy}>{t("save")}</button>
        <button type="button" className={btnGhost} onClick={onCancel}>{t("cancel")}</button>
      </div>
    </form>
  );
}

export default function LabourTab({ t, user, onChanged }) {
  const [workers, setWorkers] = useState(null);
  const [payouts, setPayouts] = useState([]);
  const [form, setForm] = useState(null);
  const [payingId, setPayingId] = useState(null);
  const [error, setError] = useState("");

  const load = useCallback(() => {
    Promise.all([api.get("/workers"), api.get("/payouts", { params: { limit: 20 } })])
      .then(([w, p]) => { setWorkers(w.data.items); setPayouts(p.data.items); })
      .catch((err) => setError(errorText(err, t)));
  }, [t]);
  useEffect(load, [load]);
  const refresh = () => { load(); onChanged(); };
  const set = (k) => (e) => setForm({ ...form, [k]: e.target.value });

  const saveWorker = async (e) => {
    e.preventDefault();
    if (!form.name.trim()) return setError(t("errRequired"));
    try {
      await api.post("/workers", { ...form, rate: Number(form.rate || 0), phone: form.phone || null, upi_id: form.upi_id || null });
      setForm(null);
      setError("");
      load();
    } catch (err) { setError(errorText(err, t)); }
  };

  const markLeft = async (w) => {
    try { await api.patch(`/workers/${w.id}`, { active: false }); load(); } catch (err) { setError(errorText(err, t)); }
  };

  return (
    <div className="space-y-3">
      {form ? (
        <form onSubmit={saveWorker} className={`${card} space-y-3`}>
          <Field label={t("name")}><input className={input} value={form.name} onChange={set("name")} autoFocus /></Field>
          <div className="grid grid-cols-2 gap-3">
            <Field label={t("trade")}><select className={input} value={form.trade} onChange={set("trade")}>{TRADES.map((x) => <option key={x} value={x}>{t(`trade_${x}`)}</option>)}</select></Field>
            <Field label={t("payType")}><select className={input} value={form.pay_type} onChange={set("pay_type")}>{PAY_TYPES.map((x) => <option key={x} value={x}>{t(`pay_${x}`)}</option>)}</select></Field>
            <Field label={t("rate")}><input className={input} type="number" inputMode="decimal" min="0" value={form.rate} onChange={set("rate")} /></Field>
            <Field label={t("phone")}><input className={input} inputMode="tel" value={form.phone} onChange={set("phone")} /></Field>
          </div>
          <Field label={t("upiId")}><input className={input} value={form.upi_id} onChange={set("upi_id")} /></Field>
          <div className="flex gap-2">
            <button className={btnPrimary}>{t("save")}</button>
            <button type="button" className={btnGhost} onClick={() => setForm(null)}>{t("cancel")}</button>
          </div>
        </form>
      ) : (
        <button className={`${btnPrimary} w-full`} onClick={() => setForm({ name: "", trade: "carpenter", pay_type: "daily", rate: "", phone: "", upi_id: "" })}>+ {t("addWorker")}</button>
      )}
      <ErrorLine text={error} />

      {workers === null ? <p className={muted}>{t("loading")}</p> : workers.length === 0 ? <p className={muted}>{t("noWorkers")}</p> : workers.map((w) => (
        <div key={w.id} className={`${card} ${w.active ? "" : "opacity-60"}`}>
          <div className="flex items-start justify-between gap-3">
            <div>
              <p className="font-semibold">{w.name}</p>
              <p className={muted}>{t(`trade_${w.trade}`)} · {t(`pay_${w.pay_type}`)}{w.rate ? ` · ${formatINR(w.rate)}` : ""}{w.phone ? ` · ${w.phone}` : ""}</p>
              {!w.active && <p className="text-sm font-semibold text-stone-600">{t("leftWork")}</p>}
            </div>
            <div className="text-right">
              <p className={muted}>{t("paidThisMonth")}</p>
              <p className="font-bold">{formatINR(w.paid_this_month)}</p>
              {w.advance_pending > 0 && <p className="mt-1 text-sm font-semibold text-amber-800">{t("advancePending")}: {formatINR(w.advance_pending)}</p>}
            </div>
          </div>
          {w.active && payingId !== w.id && (
            <div className="mt-3 flex flex-wrap gap-2">
              <button className={btnPrimary} onClick={() => setPayingId(w.id)}>{t("pay")}</button>
              <button className={btnGhost} onClick={() => markLeft(w)}>{t("markLeft")}</button>
            </div>
          )}
          {payingId === w.id && <PayoutPanel t={t} worker={w} onCancel={() => setPayingId(null)} onDone={() => { setPayingId(null); refresh(); }} />}
        </div>
      ))}

      <div className={card}>
        <h3 className="mb-2 font-semibold">{t("recentPayouts")}</h3>
        {payouts.length === 0 ? <p className={muted}>{t("nothing")}</p> : (
          <ul className="divide-y divide-stone-100 text-sm">
            {payouts.map((p) => (
              <li key={p.id} className={`flex items-start justify-between gap-2 py-2 ${p.voided ? "text-stone-400" : ""}`}>
                <span>
                  <span className={p.voided ? "line-through" : ""}>{p.paid_on} · {p.worker_name}{p.is_shop ? ` (${t("shop")})` : ""} · {t(`purpose_${p.purpose}`)}</span>
                  <span className={`ml-2 rounded-md px-2 py-0.5 text-xs font-bold ${p.voided ? "hidden" : p.has_proof ? "bg-green-100 text-green-900" : "bg-red-100 text-red-800"}`}>
                    {p.has_proof ? t("proofOk") : t("noProof")}
                  </span>
                  {p.utr && <span className="block text-xs text-stone-500">UTR {p.utr}</span>}
                  {p.bill_no && <span className="block text-xs text-stone-500">{t("billNo")} {p.bill_no}{p.bill_shop ? ` · ${p.bill_shop}` : ""}</span>}
                  {p.advance_deducted > 0 && <span className="block text-xs text-amber-800">{t("advanceTakenBack")}: {formatINR(p.advance_deducted)}</span>}
                  {p.entered_by && <span className="block text-xs text-stone-500">{t("enteredBy", { name: p.entered_by })}</span>}
                  {p.voided && <span className="block text-xs font-semibold text-red-800">{t("cancelled")}: {p.void_reason}</span>}
                  {!p.voided && user?.role === "owner" && <VoidControl t={t} path={`/payouts/${p.id}/void`} onDone={refresh} />}
                </span>
                <span className={`whitespace-nowrap font-semibold ${p.voided ? "line-through" : ""}`}>{formatINR(p.amount)} <span className="text-xs font-normal text-stone-500">{t(`method_${p.method}`)}</span></span>
              </li>
            ))}
          </ul>
        )}
      </div>
    </div>
  );
}
