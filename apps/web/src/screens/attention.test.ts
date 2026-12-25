// "All clear" is a claim about money at risk: it must never stand on an old, failed or partial answer (T6.17).
import { describe, expect, it } from "vitest";

import { countBySeverity, FRESH_MS, verdict, type AnswerState, type Attention, type AttentionItem } from "./attention";

function item(severity: AttentionItem["severity"]): AttentionItem {
  return {
    source: "bots",
    code: "MANUAL",
    severity,
    help_id: "status.pause.MANUAL",
    object: { kind: "bot", id: "b", name: null, account_id: null, account_name: null, mode: null, symbol: null },
    since_ms: null,
    count: 1,
    acknowledged: null,
    text: null,
    actions: [],
  };
}

function answer(overrides: Partial<Attention> = {}): Attention {
  return {
    as_of_ms: 1,
    all_clear: true,
    no_accounts: false,
    sources: [{ source: "positions", checked: true, reason: null }],
    items: [],
    ...overrides,
  };
}

function state(overrides: Partial<AnswerState> = {}): AnswerState {
  return { answer: answer(), failed: false, health: "ok", ageMs: 0, ...overrides };
}

const failedSource = { source: "bots", checked: false, reason: "timeout" } as const;

describe("needs attention: what the block may claim", () => {
  it("says all clear only for a fresh, complete answer over a healthy link", () => {
    expect(verdict(state())).toBe("all_clear");
    expect(verdict(state({ ageMs: FRESH_MS }))).toBe("all_clear");
  });

  it.each([
    ["a request that hangs without an error", state({ ageMs: FRESH_MS + 1 })],
    ["a failed refresh", state({ failed: true })],
    ["an unreachable backend", state({ health: "unreachable" })],
    ["a degraded backend", state({ health: "degraded" })],
    ["a link not checked yet", state({ health: "unknown" })],
    ["a clock moved back", state({ ageMs: -1 })],
  ])("marks the answer as stale after %s", (_name, input) => {
    expect(verdict(input)).toBe("stale");
    expect(verdict({ ...input, answer: answer({ all_clear: false, items: [item("CRITICAL")] }) })).toBe("stale");
  });

  it("does not trust the flag against the sources, the items or the accounts", () => {
    expect(verdict(state({ answer: answer({ sources: [failedSource] }) }))).toBe("unchecked");
    expect(verdict(state({ answer: answer({ sources: [] }) }))).toBe("unchecked");
    expect(verdict(state({ answer: answer({ all_clear: false }) }))).toBe("unchecked");
    expect(verdict(state({ answer: answer({ items: [item("INFO")] }) }))).toBe("items");
    expect(verdict(state({ answer: answer({ no_accounts: true }) }))).toBe("empty");
  });

  it("tells a short wait from a source that does not answer", () => {
    expect(verdict(state({ answer: null }))).toBe("loading");
    expect(verdict(state({ answer: null, ageMs: FRESH_MS + 1 }))).toBe("no_data");
    expect(verdict(state({ answer: null, failed: true }))).toBe("no_data");
  });

  it("counts by severity in words and leaves out the empty ones", () => {
    expect(countBySeverity([item("INFO"), item("CRITICAL"), item("INFO")])).toBe("Терміново — 1, Інфо — 2");
  });
});
