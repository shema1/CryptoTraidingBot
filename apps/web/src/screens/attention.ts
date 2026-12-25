// What the "needs attention" block may claim about its last answer (T6.17, b3-ui.md E6 and M5). "All clear" needs
// every condition at once: a fresh answer, a healthy link and every source checked. Anything else says what is missing.
import { POLL_MS } from "../api/usePolled";
import type { Schemas } from "../api/client";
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
  // Since the request of this answer was sent; without an answer, since the block started to wait.
  ageMs: number;
};

export function verdict({ answer, failed, health, ageMs }: AnswerState): Verdict {
  // A negative age means the clock moved back: the real age is unknown.
  const fresh = ageMs >= 0 && ageMs <= FRESH_MS;
  if (answer === null) return failed || !fresh ? "no_data" : "loading";
  if (failed || health !== "ok" || !fresh) return "stale";
  if (answer.no_accounts) return "empty";
  if (answer.items.length > 0) return "items";
  if (answer.all_clear && answer.sources.length > 0 && answer.sources.every((source) => source.checked)) {
    return "all_clear";
  }
  return "unchecked";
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
