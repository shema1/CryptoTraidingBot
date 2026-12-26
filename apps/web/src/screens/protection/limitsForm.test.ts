// The limits form when the saved row is broken: what it opens with, and what it says before the person saves.
import { describe, expect, it } from "vitest";

import { ApiCallError, type Schemas } from "../../api/client";
import { consequencesNow, formAfterFailure, savedForm, savedText, type Draft } from "./limitsForm";

const failure = (status: number, code: string, details: unknown = null) => new ApiCallError(status, code, "x", details);

const equity: Schemas["EquityOut"] = {
  ts_ms: 1_767_225_600_000,
  equity: "8800",
  wallet_balance: "8800",
  unrealized_pnl: "0",
  peak_equity: "10000",
  day_start_equity: "9000",
  drawdown_pct: "0.120000",
  day_pnl_pct: "-0.022222",
};

function broken(): Draft {
  const form = formAfterFailure("a1", failure(409, "RISK_CONFIG_INVALID", { version: 7 }));
  if (form === null) throw new Error("no form");
  return form.draft;
}

const now = (draft: Partial<Draft>, change: Partial<Schemas["EquityOut"]> = {}) =>
  consequencesNow({ ...broken(), ...draft }, { risk_status: "NORMAL", equity: { ...equity, ...change } });

describe("what the form opens with", () => {
  it("offers the defaults for a broken row and leaves the fields without a default empty", () => {
    const form = formAfterFailure("a1", failure(409, "RISK_CONFIG_INVALID", { version: 7 }));
    expect(form).toMatchObject({ accountId: "a1", state: "unreadable", version: 7, loosening: false });
    expect(form?.draft).toMatchObject({
      risk_per_trade_pct: "0.005",
      max_drawdown_pct: "0.10",
      max_open_positions: "3",
      min_equity_usd: "",
      max_notional_per_symbol_usd: "",
      max_funding_rate_abs: "",
    });
  });

  it("tells a broken row from limits that were never saved", () => {
    expect(formAfterFailure("a1", failure(404, "RISK_CONFIG_NOT_FOUND"))).toMatchObject({
      state: "missing",
      version: null,
    });
    expect(formAfterFailure("a1", failure(409, "RISK_CONFIG_INVALID"))).toMatchObject({
      state: "unreadable",
      version: null,
    });
  });

  it("opens no form on any other failure: the limits are unknown, not empty", () => {
    for (const caught of [
      failure(500, "INTERNAL_ERROR"),
      failure(503, "DATABASE_UNAVAILABLE"),
      failure(409, "COMMAND_REFUSED"),
      new Error("boom"),
    ]) {
      expect(formAfterFailure("a1", caught)).toBeNull();
    }
  });

  it("keeps the person's own values when the row is readable", () => {
    const limits = { ...broken(), max_leverage: "2", max_open_positions: 1, max_funding_rate_abs: null };
    const form = savedForm("a1", {
      account_id: "a1",
      version: 3,
      loosening: true,
      created_at_ms: 1,
      limits: limits as unknown as Schemas["RiskLimitsOut"],
    });
    expect(form).toMatchObject({ state: "saved", version: 3, loosening: true });
    expect(form.draft).toMatchObject({ max_leverage: "2", max_open_positions: "1", max_funding_rate_abs: "" });
  });
});

describe("what the screen says after saving", () => {
  const saved = (change: Partial<Schemas["RiskConfigSaved"]>): Schemas["RiskConfigSaved"] => ({
    account_id: "a1",
    version: 4,
    loosening: false,
    created_at_ms: 1,
    limits: broken() as unknown as Schemas["RiskLimitsOut"],
    changed: true,
    ...change,
  });

  it.each([true, false])("does not claim a save that did not happen (row was unreadable: %s)", (repaired) => {
    const text = savedText(saved({ changed: false, loosening: true }), repaired);
    expect(text).toContain("вже такі, як у формі");
    expect(text).toContain("версія 4");
    expect(text).not.toContain("Збережено");
    expect(text).not.toContain("запис є в журналі");
    // Somebody else repaired the row: the blocked entries still wait for a restart.
    expect(text.includes("перезапустіть")).toBe(repaired);
  });

  it("names the new version when there is one", () => {
    expect(savedText(saved({ loosening: true }), true)).toContain("Збережено версію 4, запис є в журналі");
    expect(savedText(saved({ loosening: true }), false)).toContain("Це послаблення");
    expect(savedText(saved({}), false)).toBe("Збережено версію 4.");
  });
});

describe("what the entered limits mean now", () => {
  it("says with numbers that the positions will be closed when the drawdown limit is already reached", () => {
    const [snapshot, drawdown] = now({ max_drawdown_pct: "0.10" });
    expect(snapshot?.text).toContain("2026-01-01 00:00:00.000 UTC");
    expect(drawdown?.severe).toBe(true);
    expect(drawdown?.text).toContain("12 %");
    expect(drawdown?.text).toContain("10 %");
    expect(drawdown?.text).toContain("за хвилину");
    expect(drawdown?.text).toContain("позиції буде закрито");
  });

  it.each([
    ["0.12", true],
    ["0.120000", true],
    ["0.1200009", true],
    ["0.120001", false],
    ["0.15", false],
  ])("counts the exact limit as reached: %s → %s", (limit, severe) => {
    expect(now({ max_drawdown_pct: limit })[1]?.severe).toBe(severe);
  });

  it("does not round a figure up to the limit", () => {
    const line = now({ max_drawdown_pct: "0.10" }, { drawdown_pct: "0.099999" })[1];
    expect(line?.severe).toBe(false);
    expect(line?.text).toContain("9.9999 %");
  });

  it("says the daily limit pauses the bots and does not close positions", () => {
    const line = now({ max_drawdown_pct: "0.15", daily_loss_limit_pct: "0.02" })[2];
    expect(line?.severe).toBe(true);
    expect(line?.text).toContain("2.2222 %");
    expect(line?.text).toContain("паузу до 00:00 UTC");
    expect(line?.text).not.toContain("закрито");
    expect(now({ max_drawdown_pct: "0.15", daily_loss_limit_pct: "0.03" })[2]?.severe).toBe(false);
    const gain = now({ max_drawdown_pct: "0.15", daily_loss_limit_pct: "0.02" }, { day_pnl_pct: "0.05" });
    expect(gain[2]?.severe).toBe(false);
  });

  // next_risk_status puts HALTED above the daily limit: only one of the two outcomes happens.
  it("says only that the positions will be closed when both limits are reached", () => {
    const lines = now({ max_drawdown_pct: "0.10", daily_loss_limit_pct: "0.02" });
    const text = lines.map((line) => line.text).join(" ");
    expect(text).toContain("всі його позиції буде закрито");
    expect(text).not.toContain("паузу");
    expect(text).not.toContain("під стопом");
    expect(lines).toHaveLength(2);
  });

  it("does not promise the positions stay when the drawdown is unknown", () => {
    const text = now({ daily_loss_limit_pct: "0.02" }, { drawdown_pct: null })
      .map((line) => line.text)
      .join(" ");
    expect(text).toContain("паузу до 00:00 UTC");
    expect(text).not.toContain("позиції лишаться під стопом");
  });

  it("tells about the pause that already holds (RESTRICTED)", () => {
    const restricted = (draft: Partial<Draft>, change: Partial<Schemas["EquityOut"]> = {}) =>
      consequencesNow({ ...broken(), ...draft }, { risk_status: "RESTRICTED", equity: { ...equity, ...change } })
        .map((line) => line.text)
        .join(" ");
    const recovered = restricted({ max_drawdown_pct: "0.15", daily_loss_limit_pct: "0.03" });
    expect(recovered).toContain("уже на паузі");
    expect(recovered).toContain("до кінця доби UTC, коли почалася");
    expect(recovered).toContain("нові ліміти її не знімуть");
    // The daily limit is reached again: the pause goes on, it does not start in a minute.
    const reachedAgain = restricted({ max_drawdown_pct: "0.15", daily_loss_limit_pct: "0.02" });
    expect(reachedAgain).toContain("уже на паузі");
    expect(reachedAgain).toContain("її вже досягнуто");
    expect(reachedAgain).not.toContain("стануть на паузу");
    // The drawdown outranks the pause here too.
    const halting = restricted({ max_drawdown_pct: "0.10" });
    expect(halting).toContain("всі його позиції буде закрито");
    expect(halting).not.toContain("паузі");
    // The pause is known even when the figures are not.
    const blind = consequencesNow(broken(), { risk_status: "RESTRICTED", equity: null });
    expect(blind.map((line) => line.text).join(" ")).toContain("уже на паузі");
    expect(now({ max_drawdown_pct: "0.15" }).map((line) => line.text).join(" ")).not.toContain("уже на паузі");
  });

  it("never says it is fine without figures", () => {
    const none = consequencesNow(broken(), { risk_status: "NORMAL", equity: null });
    expect(none).toHaveLength(1);
    expect(none[0]?.severe).toBe(true);
    expect(none[0]?.text).toContain("порівняти їх із новими межами не можна");
    const partial = now({}, { drawdown_pct: null, day_pnl_pct: null });
    expect(partial.slice(1).map((line) => line.severe)).toEqual([true, true]);
    expect(partial.map((line) => line.text).join(" ")).not.toContain("не досягнуто");
    const empty = now({ max_drawdown_pct: "", daily_loss_limit_pct: "abc" });
    expect(empty.slice(1).map((line) => line.severe)).toEqual([true, true]);
  });

  it("does not promise that new limits lift HALTED", () => {
    const lines = consequencesNow(broken(), { risk_status: "HALTED", equity });
    expect(lines).toHaveLength(1);
    expect(lines[0]?.text).toContain("HALTED");
  });
});
