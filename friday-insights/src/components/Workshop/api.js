// Own HTTP client for the Workshop app, built on the browser's fetch (no third-party library).
// Found by testing (Dec 2026): the axios version in package-lock had 34 published advisories; the phone app no
// longer ships axios at all. Same small interface as before: api.get/post/patch -> { data }, errors carry .response.
// Login is an HttpOnly cookie set by the server; nothing secret is stored by this code.
const BASE = (import.meta.env.VITE_API_BASE_URL || "/api/v1") + "/workshop";
const TIMEOUT_MS = 15000;

let onLoggedOut = () => {};
export function setLoggedOutHandler(fn) {
  onLoggedOut = fn;
}

class HttpError extends Error {
  constructor(status, data) {
    super(`HTTP ${status}`);
    this.response = { status, data };
  }
}

async function request(method, url, body, params) {
  const qs = params ? "?" + new URLSearchParams(Object.entries(params).filter(([, v]) => v !== undefined && v !== null).map(([k, v]) => [k, String(v)])) : "";
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), TIMEOUT_MS);
  let res;
  try {
    res = await fetch(BASE + url + qs, {
      method,
      credentials: "same-origin",
      cache: "no-store",
      headers: body !== undefined ? { "Content-Type": "application/json" } : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: ctrl.signal,
    });
  } catch {
    throw new Error("network"); // no .response -> "could not reach the server"
  } finally {
    clearTimeout(timer);
  }
  const text = await res.text();
  let data = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = { detail: text };
  }
  if (!res.ok) {
    if (res.status === 401 && !url.includes("/auth/login")) onLoggedOut();
    throw new HttpError(res.status, data);
  }
  return { data, status: res.status };
}

const api = {
  defaults: { baseURL: BASE },
  get: (url, opts = {}) => request("GET", url, undefined, opts.params),
  post: (url, body) => request("POST", url, body ?? {}),
  patch: (url, body) => request("PATCH", url, body ?? {}),
};

export function errorText(err, t) {
  if (!err?.response) return t("errNetwork");
  const status = err.response.status;
  const raw = err.response.data?.detail;
  const detail = typeof raw === "string" ? raw : Array.isArray(raw) ? String(raw[0]?.msg || "") : "";
  if (status === 401) return t("errLogin");
  if (status === 429) return detail.startsWith("too many requests") ? t("errTooMany") : t("locked");
  if (status === 503) return t("errBusy");
  if (status === 413) return t("errTooBig");
  if (detail.startsWith("only the owner")) return t("errOwnerOnly");
  if (detail.startsWith("current password is wrong")) return t("errWrongPassword");
  if (detail.startsWith("username already taken")) return t("errUsernameTaken");
  if (detail.startsWith("deduction is more")) return t("errDeduct");
  if (detail.startsWith("not enough stock")) return t("errNotEnoughStock");
  if (detail.startsWith("payment is more than")) return t("errMoreThanBalance");
  if (detail.startsWith("utr required")) return t("errUtr");
  if (detail.startsWith("duplicate utr")) return t("errDupUtr");
  if (detail.startsWith("duplicate bill")) return t("errDupBill");
  if (detail.startsWith("confirm the order first")) return t("errConfirmFirst");
  if (detail.startsWith("this worker is marked inactive")) return t("errWorkerLeft");
  if (detail.includes("password is too common") || detail.includes("must not contain the username")) return t("errWeakPassword");
  if (detail.includes("today or earlier")) return t("errFutureDate");
  if (detail.includes("hidden control characters")) return t("errBadText");
  if (status === 422) return t("errRequired");
  return detail || t("errNetwork");
}

export default api;
