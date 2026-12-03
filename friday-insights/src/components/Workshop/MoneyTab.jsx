import { useCallback, useEffect, useState } from "react";
import api, { errorText } from "./api";
import { METHODS, formatINR } from "./workshopStrings";
import { ErrorLine, Field, VoidControl } from "./ui";
import { btnGhost, btnPrimary, card, input, muted, today } from "./styles";

function PaymentPanel({ t, order, onDone, onCancel }) {
  const [amount, setAmount] = useState(String(order.balance_due));
  const [method, setMethod] = useState("upi");
  const [paidOn, setPaidOn] = useState(today());
  const [note, setNote] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);

  const submit = async (e) => {
    e.preventDefault();
    const a = Number(amount);
    if (!a || a <= 0) return setError(t("errPositive"));
    if (a > order.balance_due) return setError(t("errMoreThanBalance"));
    setBusy(true);
    try {
      await api.post(`/orders/${order.id}/payments`, { amount: a, method, paid_on: paidOn, note: note || null });
      onDone();
    } catch (err) {
      setError(errorText(err, t));
      setBusy(false);
    }
  };

  return (
    <form onSubmit={submit} className="mt-3 space-y-3 rounded-xl bg-stone-50 p-3">
      <div className="grid grid-cols-2 gap-3">
        <Field label={t("amount")}><input className={input} type="number" inputMode="decimal" step="any" min="0" value={amount} onChange={(e) => setAmount(e.target.value)} autoFocus /></Field>
        <Field label={t("method")}>
          <select className={input} value={method} onChange={(e) => setMethod(e.target.value)}>
            {METHODS.map((m) => <option key={m} value={m}>{t(`method_${m}`)}</option>)}
          </select>
        </Field>
        <Field label={t("paidOn")}><input className={input} type="date" max={today()} value={paidOn} onChange={(e) => setPaidOn(e.target.value)} /></Field>
        <Field label={t("moveNote")}><input className={input} value={note} onChange={(e) => setNote(e.target.value)} /></Field>
      </div>
      <ErrorLine text={error} />
      <div className="flex gap-2">
        <button className={btnPrimary} disabled={busy}>{t("save")}</button>
        <button type="button" className={btnGhost} onClick={onCancel}>{t("cancel")}</button>
      </div>
    </form>
  );
}

export default function MoneyTab({ t, user, onChanged }) {
  const [customers, setCustomers] = useState([]);
  const [orders, setOrders] = useState(null);
  const [payments, setPayments] = useState([]);
  const [onlyDue, setOnlyDue] = useState(true);
  const [customerForm, setCustomerForm] = useState(null);
  const [orderForm, setOrderForm] = useState(null);
  const [payingId, setPayingId] = useState(null);
  const [error, setError] = useState("");

  const load = useCallback(() => {
    Promise.all([api.get("/customers"), api.get("/orders", { params: { only_due: onlyDue } }), api.get("/payments", { params: { limit: 15 } })])
      .then(([c, o, p]) => { setCustomers(c.data.items); setOrders(o.data.items); setPayments(p.data.items); })
      .catch((err) => setError(errorText(err, t)));
  }, [onlyDue, t]);
  useEffect(load, [load]);
  const refresh = () => { load(); onChanged(); };

  const saveCustomer = async (e) => {
    e.preventDefault();
    if (!customerForm.name.trim()) return setError(t("errRequired"));
    try {
      const r = await api.post("/customers", { name: customerForm.name, phone: customerForm.phone || null, city: customerForm.city || null });
      setCustomerForm(null);
      setError("");
      const newId = String(r.data.item.id);
      setOrderForm((f) => (f ? { ...f, customer_id: newId } : f)); // functional update: keeps anything typed meanwhile
      load();
    } catch (err) { setError(errorText(err, t)); }
  };

  const saveOrder = async (e) => {
    e.preventDefault();
    if (!orderForm.customer_id || !orderForm.title.trim()) return setError(t("errRequired"));
    const total = Number(orderForm.total_amount);
    if (!total || total <= 0) return setError(t("errPositive"));
    try {
      await api.post("/orders", { customer_id: Number(orderForm.customer_id), title: orderForm.title, total_amount: total, due_date: orderForm.due_date || null });
      setOrderForm(null);
      setError("");
      refresh();
    } catch (err) { setError(errorText(err, t)); }
  };

  return (
    <div className="space-y-3">
      <div className="grid grid-cols-2 gap-2">
        <button className={btnPrimary} onClick={() => setOrderForm({ customer_id: "", title: "", total_amount: "", due_date: "" })}>+ {t("newOrder")}</button>
        <button className={btnGhost} onClick={() => setCustomerForm({ name: "", phone: "", city: "" })}>+ {t("addCustomer")}</button>
      </div>

      {customerForm && (
        <form onSubmit={saveCustomer} className={`${card} space-y-3`}>
          <Field label={t("name")}><input className={input} value={customerForm.name} onChange={(e) => setCustomerForm({ ...customerForm, name: e.target.value })} autoFocus /></Field>
          <div className="grid grid-cols-2 gap-3">
            <Field label={t("phone")}><input className={input} inputMode="tel" value={customerForm.phone} onChange={(e) => setCustomerForm({ ...customerForm, phone: e.target.value })} /></Field>
            <Field label={t("city")}><input className={input} value={customerForm.city} onChange={(e) => setCustomerForm({ ...customerForm, city: e.target.value })} /></Field>
          </div>
          <div className="flex gap-2">
            <button className={btnPrimary}>{t("save")}</button>
            <button type="button" className={btnGhost} onClick={() => setCustomerForm(null)}>{t("cancel")}</button>
          </div>
        </form>
      )}

      {orderForm && (
        <form onSubmit={saveOrder} className={`${card} space-y-3`}>
          <Field label={t("customer")}>
            <select className={input} value={orderForm.customer_id} onChange={(e) => setOrderForm({ ...orderForm, customer_id: e.target.value })}>
              <option value="">{t("chooseCustomer")}</option>
              {customers.map((c) => <option key={c.id} value={c.id}>{c.name}{c.city ? ` (${c.city})` : ""}</option>)}
            </select>
          </Field>
          <Field label={t("orderTitle")}><input className={input} placeholder={t("orderTitleHint")} value={orderForm.title} onChange={(e) => setOrderForm({ ...orderForm, title: e.target.value })} /></Field>
          <div className="grid grid-cols-2 gap-3">
            <Field label={t("totalAmount")}><input className={input} type="number" inputMode="decimal" step="any" min="0" value={orderForm.total_amount} onChange={(e) => setOrderForm({ ...orderForm, total_amount: e.target.value })} /></Field>
            <Field label={t("dueDate")}><input className={input} type="date" value={orderForm.due_date} onChange={(e) => setOrderForm({ ...orderForm, due_date: e.target.value })} /></Field>
          </div>
          <div className="flex gap-2">
            <button className={btnPrimary}>{t("save")}</button>
            <button type="button" className={btnGhost} onClick={() => setOrderForm(null)}>{t("cancel")}</button>
          </div>
        </form>
      )}
      <ErrorLine text={error} />

      <div className={card}>
        <div className="mb-2 flex items-center justify-between gap-2">
          <h3 className="font-semibold">{t("orders")}</h3>
          <label className="flex items-center gap-2 text-sm"><input type="checkbox" className="h-5 w-5" checked={onlyDue} onChange={(e) => setOnlyDue(e.target.checked)} /> {t("onlyDue")}</label>
        </div>
        {orders === null ? <p className={muted}>{t("loading")}</p> : orders.length === 0 ? <p className={muted}>{t("noOrders")}</p> : (
          <ul className="divide-y divide-stone-100">
            {orders.map((o) => (
              <li key={o.id} className="py-3">
                <p className="font-semibold">{o.title}</p>
                <p className={muted}>{o.customer_name}{o.customer_phone ? ` · ${o.customer_phone}` : ""}{o.due_date ? ` · ${t("dueDate")}: ${o.due_date}` : ""}</p>
                <p className="mt-1 text-sm">{formatINR(o.total_amount)} · {t("paid")} {formatINR(o.paid_amount)}</p>
                {o.balance_due > 0
                  ? <p className="font-bold text-red-800">{t("balance")}: {formatINR(o.balance_due)}</p>
                  : <p className="font-bold text-green-800">{t("fullyPaid")}</p>}
                {o.balance_due > 0 && payingId !== o.id && <button className={`${btnGhost} mt-2`} onClick={() => setPayingId(o.id)}>{t("recordPayment")}</button>}
                {payingId === o.id && <PaymentPanel t={t} order={o} onCancel={() => setPayingId(null)} onDone={() => { setPayingId(null); refresh(); }} />}
              </li>
            ))}
          </ul>
        )}
      </div>

      <div className={card}>
        <h3 className="mb-2 font-semibold">{t("recentPayments")}</h3>
        {payments.length === 0 ? <p className={muted}>{t("noPayments")}</p> : (
          <ul className="divide-y divide-stone-100 text-sm">
            {payments.map((p) => (
              <li key={p.id} className="py-2">
                <div className={`flex justify-between gap-2 ${p.voided ? "text-stone-400 line-through" : ""}`}>
                  <span>{p.paid_on} · {p.customer_name} · {p.order_title}</span>
                  <span className={`whitespace-nowrap font-semibold ${p.voided ? "" : "text-green-800"}`}>{formatINR(p.amount)} <span className="text-xs font-normal text-stone-500">{t(`method_${p.method}`)}</span></span>
                </div>
                <div className="flex flex-wrap items-center gap-x-3 text-xs text-stone-500">
                  {p.entered_by && <span>{t("enteredBy", { name: p.entered_by })}</span>}
                  {p.voided && <span className="font-semibold text-red-800">{t("cancelled")}: {p.void_reason}</span>}
                  {!p.voided && user?.role === "owner" && <VoidControl t={t} path={`/payments/${p.id}/void`} onDone={refresh} />}
                </div>
              </li>
            ))}
          </ul>
        )}
      </div>
    </div>
  );
}
