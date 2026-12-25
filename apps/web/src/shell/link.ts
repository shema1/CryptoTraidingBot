// Which commands the screen may send, given what it knows about the backend (docs/architecture/b3-ui.md, M6).
// Protective commands are never disabled by the link: the request goes out and the backend answers. Only commands
// that raise risk or start work wait for a healthy link (fail-closed). This is display only: the backend checks
// every command on its own.

export type Health = "ok" | "degraded" | "unreachable" | "unknown";
export type SocketState = "open" | "closed" | "connecting";

export type LinkState = {
  health: Health;
  socket: SocketState;
};

type Gate = "always" | "needs_link";

export const COMMANDS = {
  emergency_stop: "always",
  close_position: "always",
  ack_alert: "always",
  // A manual reconcile only blocks entries until it confirms (T6.17).
  reconcile: "always",
  pause_bot: "always",
  stop_bot: "always",
  clear_pending: "always",
  create_bot: "always",
  // Tightening passes without a dialog; a loosening is stopped at the dialog ("loosen_limits").
  save_limits: "always",
  approve_model: "always",
  invalidate_trial: "always",
  // Cancelling a job only stops work (b3-ui.md, M6).
  cancel_job: "always",

  start_bot: "needs_link",
  resume_bot: "needs_link",
  release_pause: "needs_link",
  exit_emergency_stop: "needs_link",
  release_halt: "needs_link",
  reset_anchors: "needs_link",
  loosen_limits: "needs_link",
  swap_model: "needs_link",
  rollback_model: "needs_link",
  test_entry: "needs_link",
  start_search: "needs_link",
  resume_job: "needs_link",
  restart_job: "needs_link",
  enqueue_job: "needs_link",
} as const satisfies Record<string, Gate>;

export type CommandKind = keyof typeof COMMANDS;

export function linkHealthy(link: LinkState): boolean {
  return link.health === "ok" && link.socket === "open";
}

export function commandAllowed(kind: CommandKind, link: LinkState): boolean {
  return COMMANDS[kind] === "always" || linkHealthy(link);
}
