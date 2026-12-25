// What the header and the link banner say about the link and about how fresh the data is (b3-ui.md, M5). Data that
// could not be re-read is never shown as current.
import type { Screen } from "./nav";
import type { Account, ShellData } from "./useShellData";

export type Chip = { text: string; tone: "ok" | "warn" | "bad" | "plain" };

export type LinkBannerKind = "unreachable" | "degraded" | "socket_closed";

export function linkBanner(data: Pick<ShellData, "health" | "socket">): LinkBannerKind | null {
  if (data.health === "unreachable") return "unreachable";
  if (data.health === "degraded") return "degraded";
  if (data.health === "ok" && data.socket === "closed") return "socket_closed";
  return null;
}

export function linkChip(data: ShellData): Chip {
  if (data.health === "unreachable") return { text: "Немає зв'язку", tone: "bad" };
  if (data.health === "degraded") return { text: "Бекенд з відмовою", tone: "bad" };
  if (data.health === "unknown" || data.socket === "connecting") return { text: "Перевіряю зв'язок", tone: "plain" };
  if (data.socket === "closed") return { text: "Живі оновлення обірвано", tone: "warn" };
  return { text: "Зв'язок є", tone: "ok" };
}

export function accountClass(row: Account, fresh: boolean): string {
  return ["chip", row.mode === "live" ? "chip--live" : "", fresh ? "" : "chip--stale"].filter(Boolean).join(" ");
}

export function protectionChip(data: ShellData): Chip & { screen: Screen } {
  if (!data.accountsFresh || data.accounts === null) {
    return { text: "Emergency Stop: не вдалося перевірити", tone: "warn", screen: "stop" };
  }
  const stopped = data.accounts.filter((row) => row.emergency_stop !== null).map((row) => row.account_name);
  const halted = data.accounts.filter((row) => row.risk_status === "HALTED").map((row) => row.account_name);
  const parts = [
    stopped.length > 0 ? `Emergency Stop: ${stopped.join(", ")}` : "",
    halted.length > 0 ? `HALTED: ${halted.join(", ")}` : "",
  ].filter(Boolean);
  // HALTED alone is left on the Risk screen; a running stop is handled on its own screen.
  const screen: Screen = stopped.length === 0 && halted.length > 0 ? "risk" : "stop";
  if (parts.length > 0) return { text: parts.join(" · "), tone: "bad", screen };
  return { text: "Emergency Stop: немає", tone: "plain", screen };
}

export function criticalChip(data: ShellData): Chip {
  if (!data.alertsFresh || data.alerts === null) return { text: "CRITICAL: не вдалося перевірити", tone: "warn" };
  const total = data.alerts.length;
  if (total === 0) return { text: "CRITICAL: немає", tone: "plain" };
  const open = data.alerts.filter((alert) => !alert.acknowledged).length;
  return { text: `CRITICAL: ${total} · не підтверджено ${open}`, tone: "bad" };
}
