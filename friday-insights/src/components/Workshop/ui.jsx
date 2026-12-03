import { useState } from "react";
import api, { errorText } from "./api";
import { btnGhost, input } from "./styles";

// Small shared components.
export function Field({ label, children, hint }) {
  return (
    <label className="block text-sm font-medium text-stone-700">
      <span className="mb-1 block">{label}</span>
      {children}
      {hint && <span className="mt-1 block text-xs font-normal text-stone-500">{hint}</span>}
    </label>
  );
}

export function ErrorLine({ text }) {
  return text ? <p className="text-sm font-medium text-red-700">{text}</p> : null;
}

// "Cancel entry" for the owner. Nothing is deleted: the entry stays, crossed out, with the reason.
export function VoidControl({ t, path, onDone }) {
  const [open, setOpen] = useState(false);
  const [reason, setReason] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  if (!open) return <button type="button" className="text-xs font-semibold text-red-800 underline" onClick={() => setOpen(true)}>{t("cancelEntry")}</button>;
  const submit = async () => {
    if (reason.trim().length < 3) return setError(t("errReason"));
    setBusy(true);
    try {
      await api.post(path, { reason: reason.trim() });
      onDone();
    } catch (err) {
      setError(errorText(err, t));
      setBusy(false);
    }
  };
  return (
    <div className="mt-2 space-y-2 rounded-xl bg-red-50 p-2">
      <input className={input} placeholder={t("cancelReason")} value={reason} onChange={(e) => setReason(e.target.value)} autoFocus />
      <ErrorLine text={error} />
      <div className="flex gap-2">
        <button type="button" disabled={busy} className="rounded-xl bg-red-800 px-4 py-3 text-base font-semibold text-white disabled:opacity-50" onClick={submit}>{t("confirmCancel")}</button>
        <button type="button" className={btnGhost} onClick={() => { setOpen(false); setError(""); }}>{t("keepIt")}</button>
      </div>
    </div>
  );
}
