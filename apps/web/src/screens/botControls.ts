// Start, pause, resume and stop of a bot: what each button sends and when it is disabled. Every rule lives in the
// backend; a button only hides what the row already rules out.
import type { Schemas } from "../api/client";
import type { UiError } from "../errors";
import type { CommandKind, Health } from "../shell/link";

export type BotAction = "start" | "pause" | "resume" | "stop";

export function botActionRequest(botId: string, action: BotAction) {
  return {
    command: `${action}_bot`,
    method: "POST",
    path: `/bots/${encodeURIComponent(botId)}/${action}`,
  } as const;
}

// Whether the status on screen is a guess: the source the row came from (the card or the list) failed to re-read it,
// or the backend is already unreachable while that read still hangs.
export function botRowStale({
  fromCard,
  cardError,
  listError,
  health,
}: {
  fromCard: boolean;
  cardError: UiError | null;
  listError: UiError | null;
  health: Health;
}): boolean {
  return health === "unreachable" || (fromCard ? cardError : listError) !== null;
}

// true = the button is disabled. `stale`: see `botRowStale`. A stale row never disables pause
// or stop (b3-ui.md, M6): the request goes out and the backend answers.
export function botButtonsDisabled(
  bot: Pick<Schemas["BotOut"], "status" | "model_version" | "pause_reasons">,
  { locked, stale, allowed }: { locked: boolean; stale: boolean; allowed: (kind: CommandKind) => boolean },
): Record<BotAction, boolean> {
  return {
    start: locked || !allowed("start_bot") || bot.status !== "STOPPED" || bot.model_version === null,
    pause: locked || (!stale && (bot.status === "STOPPED" || bot.pause_reasons.includes("MANUAL"))),
    resume: locked || !allowed("resume_bot") || !bot.pause_reasons.includes("MANUAL"),
    stop: locked || (!stale && bot.status === "STOPPED"),
  };
}
