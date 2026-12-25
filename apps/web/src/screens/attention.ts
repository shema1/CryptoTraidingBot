// What the "needs attention" block may claim about its last answer (T6.17, b3-ui.md E6 and M5). "All clear" needs
// every condition at once: a fresh answer, a healthy link and every source checked. Anything else says what is missing.
import { POLL_MS } from "../api/usePolled";
import type { Schemas } from "../api/client";
import { helpEntries } from "../help/resolve";
import type { Health } from "../shell/link";

export type Attention = Schemas["AttentionResponse"];
export type AttentionItem = Schemas["AttentionItem"];
export type Severity = AttentionItem["severity"];

export const FRESH_MS = 3 * POLL_MS;

export type Verdict =
  // Nothing was received yet, and the wait is still short.
  | "loading"
  // Nothing was received and the source failed or does not answer.
  | "no_data"
  // The last answer is old, failed to refresh or the link is not healthy: items stay, claims do not.
  | "stale"
  // No account in the database: there is nothing to check yet.
  | "empty"
  | "items"
  // No items, but some sources were not checked.
  | "unchecked"
  | "all_clear";

export type AnswerState = {
  answer: Attention | null;
  // The last read failed (the answer, if any, is from an earlier one).
  failed: boolean;
  health: Health;
  // Since the request of this answer was sent; without an answer, since the block started to wait (`ageMs()`).
  ageMs: number;
  // The tab is hidden. Nothing is claimed then, so that nothing old is on the screen at the moment it is shown again.
  hidden: boolean;
};

export function verdict({ answer, failed, health, ageMs, hidden }: AnswerState): Verdict {
  // A negative age means the clock moved back: the real age is unknown.
  const fresh = ageMs >= 0 && ageMs <= FRESH_MS;
  if (answer === null) return failed || !fresh ? "no_data" : "loading";
  if (failed || health !== "ok" || !fresh || hidden) return "stale";
  if (answer.no_accounts) return "empty";
  if (answer.items.length > 0) return "items";
  if (answer.all_clear && answer.sources.length > 0 && answer.sources.every((source) => source.checked)) {
    return "all_clear";
  }
  return "unchecked";
}

// Two clocks: the wall clock can be set back, the monotonic one can stop while the machine sleeps.
export type Moment = { wallMs: number; monoMs: number };

export function moment(): Moment {
  return { wallMs: Date.now(), monoMs: performance.now() };
}

// The two clocks differ by a few ms on their own; more than this means the wall clock was set back.
const CLOCK_STEP_MS = 1_000;
const REFRESH_AGE_MS = 1_000;

// Both moments must be read when they happen. A "now" kept in state lags behind the answer, and a fresh answer
// then looks as if the clock had moved back.
export function ageMs(from: Moment, now: Moment): number {
  const wall = now.wallMs - from.wallMs;
  const mono = now.monoMs - from.monoMs;
  return wall < mono - CLOCK_STEP_MS ? -1 : Math.max(wall, mono, 0);
}

type Listens = Pick<EventTarget, "addEventListener" | "removeEventListener">;

// Renders the block again when only time has passed: a hung request changes nothing else on the screen. A tab that is
// shown again also reads at once: its timers were slowed down, and the next poll may be a minute away.
export function watchAge(
  render: () => void,
  reload: () => void,
  page: Listens & Pick<Document, "visibilityState">,
  frame: Listens,
): () => void {
  const timer = setInterval(render, REFRESH_AGE_MS);
  const visibility = () => {
    render();
    if (page.visibilityState === "visible") reload();
  };
  page.addEventListener("visibilitychange", visibility);
  frame.addEventListener("focus", render);
  frame.addEventListener("pageshow", render);
  return () => {
    clearInterval(timer);
    page.removeEventListener("visibilitychange", visibility);
    frame.removeEventListener("focus", render);
    frame.removeEventListener("pageshow", render);
  };
}

// The backend names jobs, processes and their parts by code; the owner sees words (b3-ui.md, M4).
export function objectName({ source, code, object: { name } }: AttentionItem): string | null {
  if (name === null) return null;
  if (source === "jobs") return label(`status.job.kind.${name}`, name);
  if (source === "processes") return label(`status.process.role.${name}`, name);
  if (source === "liveness" && code === "task_down") {
    // `protection:BTC/USDT:USDT` is the protection of one pair.
    const cut = name.indexOf(":");
    const task = cut === -1 ? name : name.slice(0, cut);
    return label(`status.task.${task}`, task) + (cut === -1 ? "" : ` ${name.slice(cut + 1)}`);
  }
  return name;
}

// The advice only says "restart the trading process": the start command alone does not replace a running process
// (exit code 10). The whole order is one help entry, `action.restart_process`, shown next to such an advice.
export function needsRestartOrder(action: string | undefined): boolean {
  return action !== undefined && /[Пп]ерезапустіть торговий процес/.test(action);
}

function label(id: string, code: string): string {
  return helpEntries[id]?.label ?? code;
}

export const SEVERITY_LABELS: Record<Severity, string> = {
  CRITICAL: "Терміново",
  WARNING: "Увага",
  INFO: "Інфо",
};

export function countBySeverity(items: readonly AttentionItem[]): string {
  return (["CRITICAL", "WARNING", "INFO"] as const)
    .map((severity) => ({ severity, count: items.filter((item) => item.severity === severity).length }))
    .filter(({ count }) => count > 0)
    .map(({ severity, count }) => `${SEVERITY_LABELS[severity]} — ${count}`)
    .join(", ");
}
