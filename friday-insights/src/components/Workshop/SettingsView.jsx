// Settings: change password (everyone), staff logins (owner only), log out.
import { useCallback, useEffect, useState } from "react";
import api, { errorText } from "./api";
import { ErrorLine, Field } from "./ui";
import { btnGhost, btnPrimary, card, input, muted } from "./styles";

function ChangePassword({ t }) {
  const [f, setF] = useState({ current: "", next: "" });
  const [msg, setMsg] = useState("");
  const [error, setError] = useState("");
  const submit = async (e) => {
    e.preventDefault();
    setMsg("");
    if (f.next.length < 10) return setError(t("errPasswordShort"));
    try {
      await api.post("/auth/password", { current_password: f.current, new_password: f.next });
      setF({ current: "", next: "" });
      setError("");
      setMsg(t("passwordChanged"));
    } catch (err) { setError(errorText(err, t)); }
  };
  return (
    <form onSubmit={submit} className={`${card} space-y-3`}>
      <h3 className="font-semibold">{t("changePassword")}</h3>
      <Field label={t("currentPassword")}><input className={input} type="password" autoComplete="current-password" value={f.current} onChange={(e) => setF({ ...f, current: e.target.value })} /></Field>
      <Field label={t("newPassword")}><input className={input} type="password" autoComplete="new-password" value={f.next} onChange={(e) => setF({ ...f, next: e.target.value })} /></Field>
      <ErrorLine text={error} />
      {msg && <p className="text-sm font-medium text-green-800">{msg}</p>}
      <button className={btnPrimary} disabled={!f.current || !f.next}>{t("save")}</button>
    </form>
  );
}

function Staff({ t }) {
  const [users, setUsers] = useState([]);
  const [form, setForm] = useState(null);
  const [error, setError] = useState("");
  const load = useCallback(() => {
    api.get("/auth/users").then((r) => setUsers(r.data.items)).catch((err) => setError(errorText(err, t)));
  }, [t]);
  useEffect(load, [load]);

  const save = async (e) => {
    e.preventDefault();
    const username = form.username.trim().toLowerCase();
    if (!/^[a-z0-9_.]{3,40}$/.test(username) || !form.display_name.trim()) return setError(t("errRequired"));
    if (form.password.length < 10) return setError(t("errPasswordShort"));
    try {
      await api.post("/auth/users", { username, display_name: form.display_name.trim(), password: form.password, role: "staff" });
      setForm(null);
      setError("");
      load();
    } catch (err) { setError(errorText(err, t)); }
  };
  const toggle = async (u) => {
    try { await api.patch(`/auth/users/${u.id}`, { active: !u.active }); load(); } catch (err) { setError(errorText(err, t)); }
  };

  return (
    <div className={`${card} space-y-3`}>
      <h3 className="font-semibold">{t("staff")}</h3>
      <ul className="divide-y divide-stone-100">
        {users.map((u) => (
          <li key={u.id} className="flex items-center justify-between gap-2 py-2">
            <span className={u.active ? "" : "text-stone-400"}>
              <span className="font-semibold">{u.display_name}</span> <span className={muted}>@{u.username} · {t(`role_${u.role}`)} {u.is_me ? t("you") : ""}</span>
              {!u.active && <span className="ml-2 text-xs font-semibold text-red-800">{t("switchedOff")}</span>}
            </span>
            {!u.is_me && <button className={`${btnGhost} px-3 py-2 text-sm`} onClick={() => toggle(u)}>{u.active ? t("switchOff") : t("switchOn")}</button>}
          </li>
        ))}
      </ul>
      {form ? (
        <form onSubmit={save} className="space-y-3 rounded-xl bg-stone-50 p-3">
          <Field label={t("name")}><input className={input} value={form.display_name} onChange={(e) => setForm({ ...form, display_name: e.target.value })} autoFocus /></Field>
          <Field label={t("username")} hint={t("usernameHint")}><input className={input} autoCapitalize="none" autoCorrect="off" value={form.username} onChange={(e) => setForm({ ...form, username: e.target.value })} /></Field>
          <Field label={t("newPassword")}><input className={input} type="password" autoComplete="new-password" value={form.password} onChange={(e) => setForm({ ...form, password: e.target.value })} /></Field>
          <ErrorLine text={error} />
          <div className="flex gap-2">
            <button className={btnPrimary}>{t("save")}</button>
            <button type="button" className={btnGhost} onClick={() => { setForm(null); setError(""); }}>{t("cancel")}</button>
          </div>
        </form>
      ) : (
        <>
          <ErrorLine text={error} />
          <button className={btnGhost} onClick={() => setForm({ display_name: "", username: "", password: "" })}>+ {t("addStaff")}</button>
        </>
      )}
    </div>
  );
}

export default function SettingsView({ t, user, onBack, onLogout }) {
  return (
    <div className="space-y-3">
      <button className={btnGhost} onClick={onBack}>← {t("back")}</button>
      <p className={muted}>{user.display_name} · @{user.username} · {t(`role_${user.role}`)}</p>
      <ChangePassword t={t} />
      {user.role === "owner" && <Staff t={t} />}
      <button className={`${btnGhost} w-full text-red-800`} onClick={onLogout}>{t("logout")}</button>
    </div>
  );
}
