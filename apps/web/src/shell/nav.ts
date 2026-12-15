// Navigation by goals (b3-ui.md section 4). "Дані" and "Старт" appear with T6.18 and T6.21.
// The chosen screen is the only UI state kept in the browser; it holds no account data.

export type Screen = "dashboard" | "bots" | "chart" | "positions" | "orders" | "decisions" | "studio" | "risk" | "stop" | "alerts" | "help";

type Group = { title: string | null; items: readonly { id: Screen; label: string }[] };

export const NAV_GROUPS: readonly Group[] = [
  { title: null, items: [{ id: "dashboard", label: "Огляд" }] },
  {
    title: "Торгівля",
    items: [
      { id: "bots", label: "Боти" },
      { id: "positions", label: "Позиції" },
      { id: "orders", label: "Ордери" },
      { id: "chart", label: "Графік" },
      { id: "decisions", label: "Журнал рішень" },
    ],
  },
  { title: "Дослідження", items: [{ id: "studio", label: "ML Studio" }] },
  {
    title: "Захист",
    items: [
      { id: "risk", label: "Ризики" },
      { id: "stop", label: "Emergency Stop" },
      { id: "alerts", label: "Сповіщення" },
    ],
  },
  { title: null, items: [{ id: "help", label: "Довідка" }] },
];

const KEY = "tb.screen";

export function loadScreen(): Screen {
  try {
    const stored = window.localStorage.getItem(KEY);
    const known = NAV_GROUPS.flatMap((group) => group.items).find((item) => item.id === stored);
    return known?.id ?? "dashboard";
  } catch {
    return "dashboard";
  }
}

export function saveScreen(screen: Screen): void {
  try {
    window.localStorage.setItem(KEY, screen);
  } catch {
    // Storage may be blocked by the browser; the choice then lives until the reload.
  }
}
