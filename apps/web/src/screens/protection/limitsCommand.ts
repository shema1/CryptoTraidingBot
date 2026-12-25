// Saving the limits of an account. The command is "loosen_limits": tightening passes on the first request, and only
// a loosening reaches the dialog, which waits for a healthy link (shell/link.ts).
import type { Schemas } from "../../api/client";
import type { Command } from "../../confirm/command";
import type { Risk } from "./shared";

export function saveLimitsCommand(
  row: Pick<Risk, "account_id" | "account_name" | "mode">,
  body: Schemas["RiskLimitsIn"],
  done: (saved: Schemas["RiskConfigSaved"]) => void,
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
    done,
  };
}
