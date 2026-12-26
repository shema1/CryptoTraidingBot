// Saving risk limits: the backend decides what is a loosening; the UI must not get past it without the dialog.
import { afterEach, describe, expect, it, vi } from "vitest";

import type { Schemas } from "../../api/client";
import {
  closePrompt,
  confirmHeaders,
  confirmReady,
  sendCommand,
  type CommandGate,
  type CommandHost,
  type ConfirmPrompt,
} from "../../confirm/command";
import { commandAllowed, type LinkState } from "../../shell/link";
import { apiError, json, SESSION, stubFetch } from "../../testing/fakeApi";
import { saveLimitsCommand } from "./limitsCommand";

afterEach(() => vi.unstubAllGlobals());

const row = { account_id: "a1", account_name: "demo-1", mode: "demo" };

const limits: Schemas["RiskLimitsIn"] = {
  risk_per_trade_pct: "0.01",
  max_leverage: "5",
  max_open_positions: 2,
  max_total_exposure_pct: "1.5",
  max_notional_per_symbol_usd: "1000",
  daily_loss_limit_pct: "0.03",
  max_drawdown_pct: "0.15",
  max_consecutive_losses: 4,
  cooldown_bars: 3,
  max_trades_per_day: 8,
  min_liq_distance_sl_multiple: "2",
  max_slippage_bps: "20",
  min_equity_usd: "100",
  max_funding_rate_abs: null,
};

function screen() {
  const gate: CommandGate = { inflight: false, open: false };
  const state = { prompt: null as ConfirmPrompt | null };
  const host: CommandHost = {
    session: SESSION,
    onUnauthorized: () => undefined,
    onError: () => undefined,
    stopIsOpen: () => false,
    setRunning: () => undefined,
    setPrompt: (prompt) => (state.prompt = prompt),
  };
  return { gate, host, state };
}

const backend = () =>
  stubFetch((call) =>
    call.headers["X-Confirm-Token"] === undefined
      ? apiError(403, "CONFIRMATION_REQUIRED", "Потрібне підтвердження", {
          phrase: "LOOSEN RISK demo-1",
          loosened_fields: ["max_leverage"],
        })
      : json({ version: 2, changed: true, loosening: true }),
  );

describe("saving limits", () => {
  it("saves a tightening on the first request, without a dialog", async () => {
    const calls = stubFetch(() => json({ version: 2, changed: true, loosening: false }));
    const done = vi.fn();
    const { gate, host, state } = screen();

    await sendCommand(gate, host, saveLimitsCommand(row, limits, done));

    expect(calls).toHaveLength(1);
    expect(`${calls[0]?.method} ${calls[0]?.url}`).toBe("PUT http://127.0.0.1:8000/risk/accounts/a1/config");
    expect(calls[0]?.body).toEqual(limits);
    expect(calls[0]?.headers["X-Confirm-Token"]).toBeUndefined();
    expect(state.prompt).toBeNull();
    expect(done).toHaveBeenCalledOnce();
  });

  it("does not save a loosening until the person confirms it", async () => {
    const calls = backend();
    const done = vi.fn();
    const { gate, host, state } = screen();

    await sendCommand(gate, host, saveLimitsCommand(row, limits, done));

    expect(done).not.toHaveBeenCalled();
    expect(state.prompt?.title).toBe("Послабити ліміти: demo-1");
    expect(state.prompt?.phrase).toBe("LOOSEN RISK demo-1");
    expect(state.prompt?.fields).toEqual(["max_leverage"]);

    closePrompt(gate, host);
    expect(calls).toHaveLength(1);
    expect(done).not.toHaveBeenCalled();
  });

  it("confirms a loosening only with the phrase and token, and sends the same limits", async () => {
    const calls = backend();
    const done = vi.fn();
    const { gate, host, state } = screen();
    await sendCommand(gate, host, saveLimitsCommand(row, limits, done));

    await state.prompt?.run(confirmHeaders("LOOSEN RISK demo-1", "confirm-token"));

    expect(calls).toHaveLength(2);
    expect(calls[1]?.body).toEqual(limits);
    expect(calls[1]?.headers["X-Confirm-Token"]).toBe("confirm-token");
    expect(calls[1]?.headers["X-Confirm-Phrase"]).toBe("LOOSEN%20RISK%20demo-1");
    expect(done).toHaveBeenCalledOnce();
  });

  it("marks a save over unreadable limits: nothing was compared, and the consequences are shown", async () => {
    stubFetch(() =>
      apiError(403, "CONFIRMATION_REQUIRED", "Потрібне підтвердження", {
        phrase: "LOOSEN RISK demo-1",
        reason: "risk_previous_unreadable",
        unreadable_version: 7,
        loosened_fields: Object.keys(limits),
      }),
    );
    const done = vi.fn();
    const { gate, host, state } = screen();

    await sendCommand(gate, host, saveLimitsCommand(row, limits, done, ["Просадка зараз 12 %"]));

    expect(done).not.toHaveBeenCalled();
    expect(state.prompt?.previousUnreadable).toBe(true);
    expect(state.prompt?.title).toBe("Зберегти ліміти: demo-1");
    expect(state.prompt?.fields).toHaveLength(14);
    expect(state.prompt?.unreadableFacts[0]).toBe("Просадка зараз 12 %");
    expect(state.prompt?.unreadableFacts[1]).toContain("потім перезапустіть");
  });

  it("does not mark an ordinary loosening as unreadable", async () => {
    backend();
    const { gate, host, state } = screen();
    await sendCommand(gate, host, saveLimitsCommand(row, limits, vi.fn()));
    expect(state.prompt?.previousUnreadable).toBe(false);
  });

  it("does not let a loosening be confirmed while the link is bad", async () => {
    backend();
    const { gate, host, state } = screen();
    await sendCommand(gate, host, saveLimitsCommand(row, limits, vi.fn()));
    const prompt = state.prompt;
    if (prompt === null) throw new Error("no dialog");

    const readyWith = (link: LinkState) =>
      confirmReady({
        typed: prompt.phrase,
        phrase: prompt.phrase,
        token: "confirm-token",
        pending: false,
        allowed: commandAllowed(prompt.command, link),
      });

    expect(readyWith({ health: "ok", socket: "open" })).toBe(true);
    expect(readyWith({ health: "ok", socket: "closed" })).toBe(false);
    expect(readyWith({ health: "degraded", socket: "open" })).toBe(false);
    expect(readyWith({ health: "unreachable", socket: "closed" })).toBe(false);
  });
});
