// Saving the limits of an account. The command is "loosen_limits": tightening passes on the first request, and only
// a loosening reaches the dialog, which waits for a healthy link (shell/link.ts).
import type { Schemas } from "../../api/client";
import type { Command } from "../../confirm/command";
import type { Risk } from "./shared";

// The monitor may have blocked the entries until a restart, or may not have got to it: neither is promised.
export const RESTART_AFTER_SAVE =
  "Спершу збережіть ліміти, потім перезапустіть торговий процес (бекенд). Нові ліміти можуть почати діяти ще до перезапуску.";

export function saveLimitsCommand(
  row: Pick<Risk, "account_id" | "account_name" | "mode">,
  body: Schemas["RiskLimitsIn"],
  done: (saved: Schemas["RiskConfigSaved"]) => void,
  // What the entered limits do to the account right now: the dialog shows it when the saved limits are unreadable.
  consequences: readonly string[] = [],
): Command<Schemas["RiskConfigSaved"]> {
  return {
    command: "loosen_limits",
    method: "PUT",
    path: `/risk/accounts/${row.account_id}/config`,
    body,
    title: `Зберегти ліміти: ${row.account_name}`,
    confirmTitle: `Послабити ліміти: ${row.account_name}`,
    helpId: "action.loosen_limits",
    facts: [`Акаунт: ${row.account_name} (${row.mode})`],
    unreadableFacts: [...consequences, RESTART_AFTER_SAVE],
    done,
  };
}
