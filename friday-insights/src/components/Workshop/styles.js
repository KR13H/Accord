// One calm, light style (beige background, white cards). No dark mode.
export const card = "rounded-2xl border border-stone-200 bg-white p-4";
export const input = "w-full rounded-xl border border-stone-300 bg-white px-3 py-3 text-base text-stone-900 focus:border-amber-700 focus:outline-none";
const btn = "rounded-xl px-4 py-3 text-base font-semibold active:scale-[0.98] disabled:opacity-50";
export const btnPrimary = `${btn} bg-amber-800 text-white`;
export const btnGhost = `${btn} border border-stone-300 bg-white text-stone-800`;
export const muted = "text-sm text-stone-500";
export const today = () => {
  // Today's date in India (IST), so entries made at night in another time zone land on the right day.
  const d = new Date(Date.now() + (330 + new Date().getTimezoneOffset()) * 60000);
  return d.toISOString().slice(0, 10);
};
