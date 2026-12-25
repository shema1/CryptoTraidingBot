// "All clear" is a claim about money at risk: it must never stand on an old, failed or partial answer (T6.17).
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { POLL_MS } from "../api/usePolled";
import { helpEntries } from "../help/resolve";
import {
  ageMs,
  countBySeverity,
  FRESH_MS,
  moment,
  needsRestartOrder,
  objectName,
  verdict,
  watchAge,
  type AnswerState,
  type Attention,
  type AttentionItem,
  type Moment,
} from "./attention";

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
  return { answer: answer(), failed: false, health: "ok", ageMs: 0, hidden: false, ...overrides };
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
    ["the tab was hidden", state({ hidden: true })],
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

describe("needs attention: names of objects", () => {
  const named = (source: AttentionItem["source"], name: string | null, code = "X"): AttentionItem => {
    const base = item("WARNING");
    return { ...base, source, code, object: { ...base.object, name } };
  };

  it.each([
    [named("jobs", "backfill_candles"), "Свічки й funding"],
    [named("processes", "worker"), "Воркер"],
    [named("liveness", "guard_clock", "task_down"), "перевірка годинника"],
    [named("liveness", "protection:BTC/USDT:USDT", "task_down"), "захист позицій BTC/USDT:USDT"],
    [named("data_delay", "1h"), "1h"],
    // A name this build has no word for is shown as it came.
    [named("jobs", "new_kind"), "new_kind"],
    [named("bots", null), null],
  ])("shows words, not codes (%#)", (row, expected) => {
    expect(objectName(row)).toBe(expected);
  });
});

describe("needs attention: how to restart the process", () => {
  const advice = Object.values(helpEntries).flatMap(({ action }) => (action === undefined ? [] : [action]));

  it("is offered next to every advice to restart the trading process", () => {
    // Any wording: a new one that `needsRestartOrder` does not know fails here.
    const restart = advice.filter((text) => /ерезапус/.test(text) && /торгов\S+ процес/.test(text));
    expect(restart.length).toBeGreaterThan(25);
    expect(restart.filter((text) => !needsRestartOrder(text))).toEqual([]);
  });

  it("is not offered for the worker or an advice without a restart", () => {
    expect(needsRestartOrder("Перезапустіть воркер на новому коді.")).toBe(false);
    expect(needsRestartOrder("Натисніть «Звірити».")).toBe(false);
    expect(needsRestartOrder(undefined)).toBe(false);
  });
});

// The block without React: the same timers, listeners and age as in AttentionBlock.tsx. Rendering is a call.
class Page extends EventTarget {
  visibilityState: DocumentVisibilityState = "visible";

  show(value: DocumentVisibilityState) {
    this.visibilityState = value;
    this.dispatchEvent(new Event("visibilitychange"));
  }
}

function mount(latencyMs: number) {
  const page = new Page();
  const frame = new EventTarget();
  const openedAt = moment();
  let received: { askedAt: Moment } | null = null;
  let poll: ReturnType<typeof setInterval> | undefined;
  let answering = true;
  let shown = "";
  const seen: string[] = [];
  const render = () => {
    shown = verdict(
      state({
        answer: received === null ? null : answer(),
        ageMs: ageMs(received?.askedAt ?? openedAt, moment()),
        hidden: page.visibilityState === "hidden",
      }),
    );
    if (seen.at(-1) !== shown) seen.push(shown);
  };
  const read = () => {
    if (!answering) return;
    const askedAt = moment();
    setTimeout(() => {
      received = { askedAt };
      render();
    }, latencyMs);
  };
  // `usePolled`: a new tick reads at once and starts the interval again.
  const reload = () => {
    clearInterval(poll);
    read();
    poll = setInterval(read, POLL_MS);
  };
  render();
  return {
    page,
    seen,
    shown: () => shown,
    reload,
    hang: () => {
      answering = false;
    },
    // Effects run a moment after the first render.
    start: () => {
      reload();
      return watchAge(render, reload, page, frame);
    },
  };
}

describe("needs attention: age of the answer", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(1_767_225_600_000);
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  const phases = [0, 1, 8, 250, 500, 965, 999];

  it.each(phases)("a fresh answer is never called stale, after opening or a command (phase %i ms)", (phase) => {
    for (const latency of [5, 35, 900]) {
      const block = mount(latency);
      vi.advanceTimersByTime(phase);
      block.start();
      vi.advanceTimersByTime(12_000 + phase);
      block.reload();
      vi.advanceTimersByTime(20_000);
      expect(block.seen).toEqual(["loading", "all_clear"]);
      vi.clearAllTimers();
    }
  });

  it.each(phases)("an answer that is no longer refreshed becomes stale in time (phase %i ms)", (phase) => {
    const block = mount(35);
    block.start();
    vi.advanceTimersByTime(phase + 35);
    block.hang();
    vi.advanceTimersByTime(FRESH_MS - 1_000 - phase);
    expect(block.shown()).toBe("all_clear");
    vi.advanceTimersByTime(POLL_MS + 2_000);
    expect(block.shown()).toBe("stale");
  });

  it.each([2_000, 10_000, 3_600_000])("a clock moved back by %i ms leaves no claim until the next answer", (step) => {
    const block = mount(35);
    block.start();
    vi.advanceTimersByTime(12_000);
    block.hang();
    vi.setSystemTime(Date.now() - step);
    vi.advanceTimersByTime(1_000);
    expect(block.shown()).toBe("stale");
  });

  it("an old claim is gone while the tab is hidden and comes back only with a new answer", () => {
    const block = mount(35);
    block.start();
    vi.advanceTimersByTime(1_000);
    expect(block.shown()).toBe("all_clear");
    block.page.show("hidden");
    expect(block.shown()).toBe("stale");
    // The machine slept: the wall clock went on, the timers and the monotonic clock did not.
    vi.setSystemTime(Date.now() + 3_600_000);
    const before = block.seen.length;
    block.page.show("visible");
    expect(block.shown()).toBe("stale");
    // Read at once, not at the next poll.
    vi.advanceTimersByTime(35);
    expect(block.shown()).toBe("all_clear");
    expect(block.seen.slice(before)).toEqual(["all_clear"]);
  });

  it("stops the timer and the listeners with the block", () => {
    const block = mount(35);
    const stop = block.start();
    vi.advanceTimersByTime(1_000);
    stop();
    const before = block.seen.length;
    block.page.show("hidden");
    expect(block.seen.length).toBe(before);
  });

  it("takes the larger age of the two clocks, and none after a step back", () => {
    const from = { wallMs: 1_000, monoMs: 1_000 };
    expect(ageMs(from, { wallMs: 9_000, monoMs: 1_000 })).toBe(8_000);
    expect(ageMs(from, { wallMs: 8_500, monoMs: 9_000 })).toBe(8_000);
    expect(ageMs(from, { wallMs: 999, monoMs: 1_000 })).toBe(0);
    expect(ageMs(from, { wallMs: 7_000, monoMs: 9_000 })).toBeLessThan(0);
  });
});
