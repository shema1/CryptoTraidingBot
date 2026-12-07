import { describe, expect, it } from "vitest";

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
});
