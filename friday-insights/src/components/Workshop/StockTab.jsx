import { useCallback, useEffect, useState } from "react";
import api, { errorText } from "./api";
import { CATEGORIES, PAYOUT_METHODS, UNITS, formatINR } from "./workshopStrings";
import { ErrorLine, Field } from "./ui";
import { btnGhost, btnPrimary, card, input, muted } from "./styles";

const emptyMaterial = { name: "", category: "wood", unit: "piece", opening_stock: "", min_stock: "", cost_per_unit: "", supplier: "" };

function MovePanel({ t, material, mode, onDone, onCancel }) {
  const [quantity, setQuantity] = useState(mode === "adjust" ? String(material.current_stock) : "");
  const [unitCost, setUnitCost] = useState("");
  const [note, setNote] = useState("");
  const [paidShop, setPaidShop] = useState(false);
  const [shop, setShop] = useState({ method: "upi", utr: "", bill_no: "", name: material.supplier || "", amount: "" });
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);

  const price = unitCost !== "" ? Number(unitCost) : material.cost_per_unit;
  const autoAmount = Number(quantity) > 0 && price > 0 ? Math.round(Number(quantity) * price * 100) / 100 : "";
  const pct = mode === "purchase" && unitCost !== "" && material.cost_per_unit > 0
    ? Math.round(((Number(unitCost) - material.cost_per_unit) * 1000) / material.cost_per_unit) / 10 : null;

  const submit = async (e) => {
    e.preventDefault();
    const q = Number(quantity);
    if (quantity === "" || Number.isNaN(q) || q < 0 || (mode !== "adjust" && q <= 0)) return setError(t("errPositive"));
    if (mode === "use" && q > material.current_stock) return setError(t("errNotEnoughStock"));
    const body = { move_type: mode, quantity: q, note: note || null };
    if (mode === "purchase" && unitCost !== "") body.unit_cost = Number(unitCost);
    if (mode === "purchase" && paidShop) {
      const amount = Number(shop.amount || autoAmount);
      const utr = shop.utr.replace(/\s/g, "");
      if (!amount || amount <= 0) return setError(t("errPositive"));
      if (!shop.name.trim()) return setError(t("errRequired"));
      if (shop.method === "upi" && !/^\d{12}$/.test(utr)) return setError(t("errUtr"));
      body.shop_payment = { amount, method: shop.method, utr: shop.method === "upi" ? utr : null, bill_no: shop.bill_no.trim() || null, shop: shop.name.trim() };
    }
    setBusy(true);
    try {
      await api.post(`/materials/${material.id}/moves`, body);
      onDone();
    } catch (err) {
      setError(errorText(err, t));
      setBusy(false);
    }
  };
  const setS = (k) => (e) => setShop({ ...shop, [k]: e.target.value });

  return (
    <form onSubmit={submit} className="mt-3 space-y-3 rounded-xl bg-stone-50 p-3">
      <Field label={`${mode === "adjust" ? t("newCount") : t("quantity")} (${t(`unit_${material.unit}`)})`}>
        <input className={input} type="number" inputMode="decimal" step="any" min="0" value={quantity} onChange={(e) => setQuantity(e.target.value)} autoFocus />
      </Field>
      {mode === "purchase" && (
        <Field label={t("purchaseCost")}>
          <input className={input} type="number" inputMode="decimal" step="any" min="0" value={unitCost} onChange={(e) => setUnitCost(e.target.value)} />
        </Field>
      )}
      {pct !== null && pct >= 15 && (
        <p className="rounded-lg bg-amber-100 p-2 text-sm font-semibold text-amber-900">
          {t("priceWarn", { pct, old: formatINR(material.cost_per_unit), unit: t(`unit_${material.unit}`) })}
        </p>
      )}
      <Field label={t("moveNote")}><input className={input} value={note} onChange={(e) => setNote(e.target.value)} /></Field>
      {mode === "purchase" && (
        <div className="space-y-3 rounded-xl border border-stone-200 bg-white p-3">
          <label className="flex items-center gap-2 text-base font-semibold">
            <input type="checkbox" className="h-5 w-5" checked={paidShop} onChange={(e) => setPaidShop(e.target.checked)} /> {t("paidShopNow")}
          </label>
          {!paidShop && <p className="text-xs text-stone-500">{t("paidShopHint")}</p>}
          {paidShop && (
            <>
              <div className="grid grid-cols-2 gap-3">
                <Field label={t("billShop")}><input className={input} value={shop.name} onChange={setS("name")} /></Field>
                <Field label={t("amount")}><input className={input} type="number" inputMode="decimal" step="any" min="0" placeholder={String(autoAmount)} value={shop.amount} onChange={setS("amount")} /></Field>
                <Field label={t("method")}>
                  <select className={input} value={shop.method} onChange={setS("method")}>{PAYOUT_METHODS.map((m) => <option key={m} value={m}>{t(`method_${m}`)}</option>)}</select>
                </Field>
                <Field label={t("billNo")}><input className={input} value={shop.bill_no} onChange={setS("bill_no")} /></Field>
              </div>
              {shop.method === "upi" && (
                <Field label={t("utr")} hint={t("utrHelp")}><input className={input} inputMode="numeric" maxLength={14} value={shop.utr} onChange={setS("utr")} /></Field>
              )}
            </>
          )}
        </div>
      )}
      <ErrorLine text={error} />
      <div className="flex gap-2">
        <button className={btnPrimary} disabled={busy}>{t("save")}</button>
        <button type="button" className={btnGhost} onClick={onCancel}>{t("cancel")}</button>
      </div>
    </form>
  );
}

function History({ t, material }) {
  const [moves, setMoves] = useState(null);
  useEffect(() => {
    api.get(`/materials/${material.id}/moves`).then((r) => setMoves(r.data.moves)).catch(() => setMoves([]));
  }, [material.id, material.current_stock]);
  if (!moves) return <p className={`mt-2 ${muted}`}>{t("loading")}</p>;
  return (
    <ul className="mt-3 divide-y divide-stone-100 text-sm">
      {moves.map((m) => (
        <li key={m.id} className="flex justify-between py-2">
          <span>{m.date} · {t(`move_${m.move_type}`)}{m.note ? ` · ${m.note}` : ""}</span>
          <span className={m.quantity < 0 ? "text-red-700" : "text-green-800"}>{m.quantity > 0 ? "+" : ""}{m.quantity}</span>
        </li>
      ))}
    </ul>
  );
}

export default function StockTab({ t, onChanged }) {
  const [items, setItems] = useState(null);
  const [form, setForm] = useState(null);
  const [error, setError] = useState("");
  const [active, setActive] = useState({ id: null, mode: null });

  const load = useCallback(() => {
    api.get("/materials").then((r) => setItems(r.data.items)).catch((err) => setError(errorText(err, t)));
  }, [t]);
  useEffect(load, [load]);
  const refresh = () => { load(); onChanged(); };
  const set = (key) => (e) => setForm({ ...form, [key]: e.target.value });

  const saveMaterial = async (e) => {
    e.preventDefault();
    if (!form.name.trim()) return setError(t("errRequired"));
    try {
      await api.post("/materials", {
        ...form,
        opening_stock: Number(form.opening_stock || 0),
        min_stock: Number(form.min_stock || 0),
        cost_per_unit: Number(form.cost_per_unit || 0),
        supplier: form.supplier || null,
      });
      setForm(null);
      setError("");
      refresh();
    } catch (err) {
      setError(errorText(err, t));
    }
  };

  const total = (items || []).reduce((s, m) => s + m.stock_value, 0);

  return (
    <div className="space-y-3">
      {form ? (
        <form onSubmit={saveMaterial} className={`${card} space-y-3`}>
          <Field label={t("name")}><input className={input} value={form.name} onChange={set("name")} autoFocus /></Field>
          <div className="grid grid-cols-2 gap-3">
            <Field label={t("category")}>
              <select className={input} value={form.category} onChange={set("category")}>
                {CATEGORIES.map((c) => <option key={c} value={c}>{t(`cat_${c}`)}</option>)}
              </select>
            </Field>
            <Field label={t("unit")}>
              <select className={input} value={form.unit} onChange={set("unit")}>
                {UNITS.map((u) => <option key={u} value={u}>{t(`unit_${u}`)}</option>)}
              </select>
            </Field>
            <Field label={t("openingStock")}><input className={input} type="number" inputMode="decimal" step="any" min="0" value={form.opening_stock} onChange={set("opening_stock")} /></Field>
            <Field label={t("minStock")}><input className={input} type="number" inputMode="decimal" step="any" min="0" value={form.min_stock} onChange={set("min_stock")} /></Field>
            <Field label={t("costPerUnit")}><input className={input} type="number" inputMode="decimal" step="any" min="0" value={form.cost_per_unit} onChange={set("cost_per_unit")} /></Field>
            <Field label={t("supplier")}><input className={input} value={form.supplier} onChange={set("supplier")} /></Field>
          </div>
          <ErrorLine text={error} />
          <div className="flex gap-2">
            <button className={btnPrimary}>{t("save")}</button>
            <button type="button" className={btnGhost} onClick={() => { setForm(null); setError(""); }}>{t("cancel")}</button>
          </div>
        </form>
      ) : (
        <button className={`${btnPrimary} w-full`} onClick={() => setForm(emptyMaterial)}>+ {t("addMaterial")}</button>
      )}
      {!form && <ErrorLine text={error} />}
      {items && items.length > 0 && <p className={muted}>{t("stockValue", { amount: formatINR(total) })}</p>}

      {items === null ? <p className={muted}>{t("loading")}</p> : items.length === 0 ? <p className={muted}>{t("noMaterials")}</p> : items.map((m) => {
        const open = active.id === m.id;
        return (
          <div key={m.id} className={card}>
            <div className="flex items-start justify-between gap-3">
              <div>
                <p className="font-semibold">{m.name} {m.is_low && <span className="ml-1 rounded-md bg-red-100 px-2 py-0.5 text-xs font-bold text-red-800">{t("low")}</span>}</p>
                <p className={muted}>{t(`cat_${m.category}`)} · {formatINR(m.cost_per_unit)}/{t(`unit_${m.unit}`)}{m.supplier ? ` · ${m.supplier}` : ""}</p>
              </div>
              <p className="whitespace-nowrap text-xl font-bold">{m.current_stock} <span className="text-sm font-normal">{t(`unit_${m.unit}`)}</span></p>
            </div>
            <div className="mt-3 grid grid-cols-2 gap-2 sm:grid-cols-4">
              <button className={btnGhost} onClick={() => setActive({ id: m.id, mode: "purchase" })}>+ {t("stockIn")}</button>
              <button className={btnGhost} onClick={() => setActive({ id: m.id, mode: "use" })}>− {t("stockOut")}</button>
              <button className={btnGhost} onClick={() => setActive({ id: m.id, mode: "adjust" })}>{t("countFix")}</button>
              <button className={btnGhost} onClick={() => setActive(open && active.mode === "history" ? { id: null } : { id: m.id, mode: "history" })}>
                {open && active.mode === "history" ? t("hideHistory") : t("history")}
              </button>
            </div>
            {open && ["purchase", "use", "adjust"].includes(active.mode) && (
              <MovePanel key={active.mode} t={t} material={m} mode={active.mode}
                onCancel={() => setActive({ id: null })} onDone={() => { setActive({ id: null }); refresh(); }} />
            )}
            {open && active.mode === "history" && <History t={t} material={m} />}
          </div>
        );
      })}
    </div>
  );
}
