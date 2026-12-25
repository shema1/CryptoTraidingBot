import { afterEach, describe, expect, it, vi } from "vitest";

import type { ApiCallError, Schemas } from "../api/client";
import { sendCommand } from "../confirm/command";
import type { UiError } from "../errors";
import { commandAllowed, type CommandKind, type LinkState } from "../shell/link";
import { apiError, SESSION, stubFetch } from "../testing/fakeApi";
import { botActionRequest, botButtonsDisabled, botRowStale, type BotAction } from "./botControls";

afterEach(() => vi.unstubAllGlobals());

type Row = Pick<Schemas["BotOut"], "status" | "model_version" | "pause_reasons">;

const bot = (status: string, pause_reasons: string[] = []): Row => ({ status, pause_reasons, model_version: "v1" });
const healthy = (kind: CommandKind) => commandAllowed(kind, { health: "ok", socket: "open" });

function enabled(row: Row, state: Partial<Parameters<typeof botButtonsDisabled>[1]> = {}): BotAction[] {
  const disabled = botButtonsDisabled(row, { locked: false, stale: false, allowed: healthy, ...state });
  return (["start", "pause", "resume", "stop"] as const).filter((action) => !disabled[action]);
}

describe("bot buttons by status", () => {
  it.each<[string, string[], BotAction[]]>([
    ["STOPPED", [], ["start"]],
    ["STARTING", [], ["pause", "stop"]],
    ["RECONCILING", [], ["pause", "stop"]],
    ["RUNNING", [], ["pause", "stop"]],
    ["PAUSED", ["MANUAL"], ["resume", "stop"]],
    ["PAUSED", ["DRIFT"], ["pause", "stop"]],
    ["PAUSED", ["DRIFT", "MANUAL"], ["resume", "stop"]],
    ["ERROR", [], ["pause", "stop"]],
    ["EMERGENCY_STOP", [], ["pause", "stop"]],
  ])("%s %j → %j", (status, reasons, expected) => {
    expect(enabled(bot(status, reasons))).toEqual(expected);
  });

  it("does not offer to start a bot without a model", () => {
    expect(enabled({ ...bot("STOPPED"), model_version: null })).toEqual([]);
  });

  it("locks every button while a command is in flight or its dialog is open", () => {
    for (const row of [bot("STOPPED"), bot("RUNNING"), bot("PAUSED", ["MANUAL"])]) {
      expect(enabled(row, { locked: true })).toEqual([]);
    }
  });

  it("never disables pause and stop by a row it could not re-read (b3-ui.md, M6)", () => {
    for (const row of [bot("STOPPED"), bot("PAUSED", ["MANUAL"]), bot("RUNNING")]) {
      expect(enabled(row, { stale: true })).toEqual(expect.arrayContaining(["pause", "stop"]));
    }
    // Start and resume still follow the row: the backend checks them anyway.
    expect(enabled(bot("RUNNING"), { stale: true })).toEqual(["pause", "stop"]);
    expect(enabled(bot("RUNNING"), { stale: true, locked: true })).toEqual([]);
  });

  it("takes staleness from the source the row came from", () => {
    const sources = { cardError: null, listError: null, health: "ok" as const };
    expect(botRowStale({ ...sources, fromCard: true })).toBe(false);
    expect(botRowStale({ ...sources, fromCard: false })).toBe(false);
    expect(botRowStale({ ...sources, fromCard: true, cardError: "впало" })).toBe(true);
    expect(botRowStale({ ...sources, fromCard: false, listError: "впало" })).toBe(true);
    // The other source's failure says nothing about this row.
    expect(botRowStale({ ...sources, fromCard: true, listError: "впало" })).toBe(false);
    expect(botRowStale({ ...sources, fromCard: false, cardError: "впало" })).toBe(false);
  });

  it("keeps pause and stop once the backend is unreachable, before the card request has failed", () => {
    // The card read still hangs: no error yet, and the old row says STOPPED.
    const stale = botRowStale({ fromCard: true, cardError: null, listError: null, health: "unreachable" });
    const allowed = (kind: CommandKind) => commandAllowed(kind, { health: "unreachable", socket: "closed" });

    expect(stale).toBe(true);
    expect(enabled(bot("STOPPED"), { stale, allowed })).toEqual(["pause", "stop"]);
    expect(enabled(bot("PAUSED", ["MANUAL"]), { stale, allowed })).toEqual(["pause", "stop"]);
  });

  it("blocks start and resume on a bad link and keeps pause and stop", () => {
    const links: LinkState[] = [
      { health: "unreachable", socket: "closed" },
      { health: "degraded", socket: "open" },
      { health: "ok", socket: "closed" },
      { health: "unknown", socket: "connecting" },
    ];
    for (const link of links) {
      const allowed = (kind: CommandKind) => commandAllowed(kind, link);
      expect(enabled(bot("STOPPED"), { allowed })).toEqual([]);
      expect(enabled(bot("RUNNING"), { allowed })).toEqual(["pause", "stop"]);
      expect(enabled(bot("PAUSED", ["MANUAL"]), { allowed })).toEqual(["stop"]);
    }
  });
});

describe("bot button requests", () => {
  it.each<[BotAction, CommandKind]>([
    ["start", "start_bot"],
    ["pause", "pause_bot"],
    ["resume", "resume_bot"],
    ["stop", "stop_bot"],
  ])("%s posts to its own endpoint as %s", (action, command) => {
    expect(botActionRequest("b 1", action)).toEqual({ command, method: "POST", path: `/bots/b%201/${action}` });
  });

  it.each<BotAction>(["start", "pause", "stop"])("shows the person why %s was refused", async (action) => {
    const calls = stubFetch(() => apiError(409, "COMMAND_REFUSED", "Відмова: position_open"));
    const errors: UiError[] = [];
    const done = vi.fn();

    await sendCommand(
      { inflight: false, open: false },
      {
        session: SESSION,
        onUnauthorized: () => undefined,
        onError: (error) => errors.push(error),
        stopIsOpen: () => false,
        setRunning: () => undefined,
        setPrompt: () => undefined,
      },
      { ...botActionRequest("b1", action), title: action, helpId: `action.${action}_bot`, done },
    );

    expect(calls.map((call) => `${call.method} ${call.url}`)).toEqual([`POST http://127.0.0.1:8000/bots/b1/${action}`]);
    expect((errors[0] as ApiCallError).message).toBe("Відмова: position_open");
    expect(done).not.toHaveBeenCalled();
  });
});
