import { describe, expect, it } from "vitest";

import { REQUIRED_HELP_IDS } from "./catalog";
import { formatLiveRisk, multiplyDecimal, smallerDecimal } from "./live";
import {
  fieldConstraints,
  formatDefault,
  formatRange,
  helpCoverageProblems,
  helpEntries,
  parseHelp,
  resolveFieldHelp,
} from "./resolve";

const riskPerTrade = "risk.risk_per_trade_pct";

// Screen sources as text: a help id typed on a screen must exist in the help file (T6.12). Plain `.ts` modules
// count too: command definitions and screen rules name help ids (T6.22). Not `catalog.ts`: it lists every id, so
// with it in the scan "a screen names this id" would pass without reading a single screen.
const screenSources = import.meta.glob<string>(
  ["../**/*.tsx", "../**/*.ts", "!../**/*.test.ts", "!../help/catalog.ts"],
  { query: "?raw", import: "default", eager: true },
);

function literalHelpIds(sources: Record<string, string>): string[] {
  const ids = new Set<string>();
  // Any string literal shaped like a help id: <FieldHelp id="…">, helpId: "…" and ids passed as arguments.
  const pattern = /"((?:action|bot|ml|column|metric|status|risk|keys|chart|session)\.[A-Za-z0-9_.]+)"/gu;
  for (const text of Object.values(sources)) {
    for (const match of text.matchAll(pattern)) {
      if (match[1] !== undefined) ids.add(match[1]);
    }
  }
  return [...ids].sort();
}

describe("help coverage", () => {
  it("fails when a config field has no help entry", () => {
    const spec = fieldConstraints["risk.max_leverage"];
    if (spec === undefined) throw new Error("risk.max_leverage missing from openapi-fields.json");
    const problems = helpCoverageProblems({ ...fieldConstraints, "risk.missing_limit": spec }, helpEntries);
    expect(problems).toContain("risk.missing_limit: немає запису довідки");
  });

  it("covers every OpenAPI config field", () => {
    expect(Object.keys(fieldConstraints).length).toBeGreaterThan(0);
    expect(helpCoverageProblems(fieldConstraints, helpEntries)).toEqual([]);
  });

  it("reads default and range from the schema, not from the help copy", () => {
    const spec = fieldConstraints[riskPerTrade];
    expect(spec).toBeDefined();
    if (spec === undefined) return;
    const resolved = resolveFieldHelp(riskPerTrade);
    expect(helpEntries[riskPerTrade]?.default).toBe("from-openapi");
    expect(helpEntries[riskPerTrade]?.range).toBe("from-openapi");
    expect(resolved?.defaultLabel).toBe(formatDefault(spec));
    expect(resolved?.rangeLabel).toBe(formatRange(spec));
    expect(resolved?.defaultLabel).toBe("0.005");
    expect(resolved?.rangeLabel).toBe("більше за 0 і до 0.02");
  });

  it("says when a limit has no default", () => {
    expect(resolveFieldHelp("risk.min_equity_usd")?.defaultLabel).toBe("немає — поле обов'язкове");
    expect(resolveFieldHelp("risk.max_funding_rate_abs")?.defaultLabel).toBe("не задано");
    expect(resolveFieldHelp("risk.max_funding_rate_abs")?.rangeLabel).toBe("більше за 0 і менше за 1");
  });

  it("rejects a default copied into the help file", () => {
    expect(() =>
      parseHelp({
        "risk.copied": { short: "Текст", level: "popover", default: "0.5", range: "from-openapi" },
      }),
    ).toThrow(/from-openapi/);
  });

  it("keeps a status hint as a tooltip without a schema default", () => {
    const resolved = resolveFieldHelp("status.PAUSED");
    expect(resolved?.level).toBe("tooltip");
    expect(resolved?.defaultLabel).toBeUndefined();
    expect(resolved?.short.length).toBeGreaterThan(0);
  });

  it("covers every place listed for hints", () => {
    expect([...REQUIRED_HELP_IDS].sort()).toEqual(Object.keys(helpEntries).sort());
    expect(Object.keys(fieldConstraints).sort()).toEqual(
      REQUIRED_HELP_IDS.filter((id) => id.startsWith("risk.")).sort(),
    );
  });

  it("knows every help id a screen names", () => {
    const used = literalHelpIds(screenSources);
    expect(used).toContain("action.release_pause");
    // Passed as an argument, not as a prop: the scan must still see it.
    expect(used).toContain("action.start_bot");
    expect(used).toContain("action.close_position");
    expect(used.filter((id) => helpEntries[id] === undefined)).toEqual([]);
  });

  it("explains the consequences of every bot, position and trial command", () => {
    for (const id of [
      "action.create_bot",
      "action.start_bot",
      "action.start_live",
      "action.pause_bot",
      "action.resume_bot",
      "action.stop_bot",
      "action.swap_model",
      "action.clear_pending",
      "action.rollback_model",
      "action.test_entry",
      "action.close_position",
      "action.invalidate_trial",
    ]) {
      const entry = helpEntries[id];
      expect(entry?.level, id).toBe("popover");
      expect(entry?.long, id).toBeTruthy();
      expect(entry?.warning, id).toBeTruthy();
    }
  });

  it("gives risk popovers the five parts and schema bounds", () => {
    for (const id of REQUIRED_HELP_IDS.filter((item) => item.startsWith("risk."))) {
      const entry = helpEntries[id];
      const resolved = resolveFieldHelp(id);
      expect(entry?.level, id).toBe("popover");
      expect(entry?.long, id).toBeTruthy();
      expect(entry?.example, id).toBeTruthy();
      expect(entry?.warning, id).toMatch(/підтвердж/);
      expect(entry?.default, id).toBe("from-openapi");
      expect(entry?.range, id).toBe("from-openapi");
      expect(resolved?.defaultLabel, id).toBeTruthy();
      expect(resolved?.rangeLabel, id).toBeTruthy();
    }
  });

  it("keeps settings and dangerous actions as popovers, statuses as tooltips", () => {
    for (const id of REQUIRED_HELP_IDS) {
      const entry = helpEntries[id];
      expect(entry, id).toBeDefined();
      if (entry === undefined) continue;
      const popover =
        id.startsWith("risk.") ||
        id.startsWith("bot.") ||
        id.startsWith("ml.") ||
        id.startsWith("action.") ||
        id.startsWith("keys.check") ||
        id.startsWith("keys.rights") ||
        id.startsWith("keys.no_withdraw") ||
        id.startsWith("keys.replace");
      expect(entry.level, id).toBe(popover ? "popover" : "tooltip");
      if (popover && !id.startsWith("risk.")) {
        expect(entry.long, id).toBeTruthy();
        expect(entry.example, id).toBeTruthy();
        expect(entry.default, id).toBeUndefined();
      }
      if (id.startsWith("action.")) expect(entry.warning, id).toMatch(/підтвердж|Реальні|всі режими|не пауза/);
    }
  });

  it("states the risk boundaries the engine actually uses", () => {
    expect(helpEntries["risk.daily_loss_limit_pct"]?.long).toMatch(/00:00 UTC/);
    expect(helpEntries["risk.daily_loss_limit_pct"]?.long).toMatch(/або нижче/);
    expect(helpEntries["risk.max_drawdown_pct"]?.long).toMatch(/HALTED/);
    expect(helpEntries["risk.min_equity_usd"]?.long).toMatch(/Рівно/);
    expect(helpEntries["risk.max_slippage_bps"]?.long).toMatch(/строго більше/);
    expect(helpEntries["risk.max_funding_rate_abs"]?.short).toMatch(/Порожньо/);
    expect(helpEntries["risk.cooldown_bars"]?.long).toMatch(/посилення/);
    expect(helpEntries["status.ENTRY_FILLED_UNPROTECTED"]?.short).toMatch(/примусово/);
    expect(helpEntries["status.SUBMISSION_UNKNOWN"]?.short).toMatch(/не повторюється/);
  });

  it("shows an example sentence only under the «Приклад.» label (T6.6)", () => {
    // A dialog printed `help.example` as plain text, and the owner read it as a description of his own change.
    // A file that prints the example as a child element must carry the label; dialogs use <HelpExample>.
    const bare = /(?:^|>)\s*\{\s*help\??\.example\s*\}/mu;
    const offenders = Object.entries(screenSources)
      .filter(([, text]) => bare.test(text) && !text.includes("Приклад."))
      .map(([path]) => path);
    expect(offenders).toEqual([]);
  });
});

const sampleBasis = { sizingEquityUsd: "1000", dayStartEquityUsd: "1000", peakEquityUsd: "1000" };

describe("live risk illustration", () => {
  it("multiplies decimal strings without binary float residue", () => {
    expect(multiplyDecimal("0.1", "0.2")).toBe("0.02");
    expect(multiplyDecimal("1000", "0.005")).toBe("5");
    expect(multiplyDecimal("1e-3", "1")).toBeUndefined();
    expect(multiplyDecimal("-1", "1000")).toBe("-1000");
  });

  it("shows the stop-loss cap, the daily floor and the drawdown floor", () => {
    expect(formatLiveRisk("risk.risk_per_trade_pct", "0.005", sampleBasis)).toBe(
      "За капіталом для розміру 1000 USDT стеля збитку на стопі — 5 USDT. Це не розмір ордера: його рахує Risk Engine.",
    );
    expect(formatLiveRisk("risk.daily_loss_limit_pct", "0.02", sampleBasis)).toContain("980");
    expect(formatLiveRisk("risk.daily_loss_limit_pct", "0.02", sampleBasis)).toContain("або нижче");
    expect(formatLiveRisk("risk.max_drawdown_pct", "0.10", sampleBasis)).toContain("900");
    expect(formatLiveRisk("risk.max_total_exposure_pct", "1.5", sampleBasis)).toContain("1500");
    expect(formatLiveRisk("risk.max_leverage", "3", sampleBasis)).toContain("3000");
  });

  it("keeps the engine's equality rules", () => {
    expect(formatLiveRisk("risk.max_slippage_bps", "15", sampleBasis)).toContain("0.15%");
    expect(formatLiveRisk("risk.max_slippage_bps", "15", sampleBasis)).toContain("рівно стільки ще проходить");
    expect(formatLiveRisk("risk.max_funding_rate_abs", "0.0001", sampleBasis)).toContain("0.01%");
    expect(formatLiveRisk("risk.max_funding_rate_abs", "", sampleBasis)).toContain("вимкнено");
    expect(formatLiveRisk("risk.min_equity_usd", "200", sampleBasis)).toContain("Рівно 200 USDT ще дозволено");
    expect(formatLiveRisk("risk.max_open_positions", "3", sampleBasis)).toContain("або більше");
  });

  it("picks the smaller equity figure for the sizing illustration", () => {
    expect(smallerDecimal("1100", "880")).toBe("880");
    expect(smallerDecimal("100.50", "100.5")).toBe("100.5");
    expect(smallerDecimal("10", "-1")).toBeUndefined();
  });

  it("stays quiet without a value or a usable basis", () => {
    expect(formatLiveRisk("risk.risk_per_trade_pct", undefined, sampleBasis)).toBeUndefined();
    expect(formatLiveRisk("risk.risk_per_trade_pct", "0.005", {})).toBeUndefined();
    expect(formatLiveRisk("risk.max_open_positions", "3.5", sampleBasis)).toBeUndefined();
    expect(formatLiveRisk("status.PAUSED", "1", sampleBasis)).toBeUndefined();
  });
});
