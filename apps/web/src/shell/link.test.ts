import { describe, expect, it } from "vitest";

import { COMMANDS, commandAllowed, type CommandKind, type LinkState } from "./link";

const healths: readonly LinkState["health"][] = ["ok", "degraded", "unreachable", "unknown"];
const sockets: readonly LinkState["socket"][] = ["open", "closed", "connecting"];
const links: LinkState[] = healths.flatMap((health) => sockets.map((socket) => ({ health, socket })));

const kinds = Object.keys(COMMANDS) as CommandKind[];

describe("command availability (b3-ui.md, M6)", () => {
  it("never disables Emergency Stop, closing, stopping or acknowledging", () => {
    const protective: CommandKind[] = [
      "emergency_stop",
      "close_position",
      "ack_alert",
      "reconcile",
      "pause_bot",
      "stop_bot",
      "clear_pending",
      "cancel_job",
    ];
    for (const link of links) {
      for (const kind of protective) {
        expect(commandAllowed(kind, link), `${kind} ${link.health}/${link.socket}`).toBe(true);
      }
    }
  });

  it("disables commands that raise risk or start work unless health is ok and the socket is open", () => {
    const risky: CommandKind[] = [
      "start_bot",
      "resume_bot",
      "release_pause",
      "exit_emergency_stop",
      "release_halt",
      "reset_anchors",
      "loosen_limits",
      "swap_model",
      "rollback_model",
      "test_entry",
      "start_search",
      "resume_job",
      "restart_job",
      "enqueue_job",
    ];
    for (const link of links) {
      const healthy = link.health === "ok" && link.socket === "open";
      for (const kind of risky) {
        expect(commandAllowed(kind, link), `${kind} ${link.health}/${link.socket}`).toBe(healthy);
      }
    }
  });

  it("lists every command in exactly one of the two groups", () => {
    const gated = kinds.filter((kind) => COMMANDS[kind] === "needs_link").sort();
    expect(gated).toEqual(
      [
        "enqueue_job",
        "exit_emergency_stop",
        "loosen_limits",
        "release_halt",
        "release_pause",
        "reset_anchors",
        "resume_bot",
        "restart_job",
        "resume_job",
        "rollback_model",
        "start_bot",
        "start_search",
        "swap_model",
        "test_entry",
      ].sort(),
    );
  });
});
