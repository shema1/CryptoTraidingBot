// Lost link: what could not be re-read is marked, never shown as current (b3-ui.md, M5). Fake WebSocket, fetch and
// timers; no DOM.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { openUiSocket } from "../api/socket";
import { afterFailure, sourceNotice } from "../api/usePolled";
import { heartbeatState } from "../screens/heartbeat";
import { apiError, json, SESSION, stubFetch } from "../testing/fakeApi";
import { accountClass, criticalChip, linkBanner, linkChip, protectionChip } from "./chips";
import { alertsEvent, newShellOrder, pollShell, type Account, type ShellData } from "./useShellData";

class FakeSocket {
  static all: FakeSocket[] = [];
  readonly sent: unknown[] = [];
  private readonly listeners = new Map<string, ((event: unknown) => void)[]>();
  constructor(readonly url: string) {
    FakeSocket.all.push(this);
  }
  addEventListener(type: string, listener: (event: unknown) => void) {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener]);
  }
  send(data: string) {
    this.sent.push(JSON.parse(data));
  }
  close() {
    this.emit("close", { code: 1000 });
  }
  emit(type: string, event: unknown = {}) {
    for (const listener of this.listeners.get(type) ?? []) listener(event);
  }
}

beforeEach(() => {
  FakeSocket.all = [];
  vi.useFakeTimers();
  vi.stubGlobal("window", globalThis);
  vi.stubGlobal("WebSocket", FakeSocket);
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

function socket(index: number): FakeSocket {
  const found = FakeSocket.all[index];
  if (found === undefined) throw new Error(`no socket ${index}`);
  return found;
}

describe("live updates socket", () => {
  function open() {
    const states: boolean[] = [];
    const events: unknown[] = [];
    const authFail = vi.fn();
    const close = openUiSocket(
      SESSION,
      ["alerts"],
      (_channel, data) => events.push(data),
      authFail,
      (isOpen) => states.push(isOpen),
    );
    return { states, events, authFail, close };
  }

  it("reports a lost connection at once, reconnects and subscribes again", async () => {
    const { states, events } = open();
    socket(0).emit("open");
    expect(states).toEqual([true]);

    socket(0).emit("close", { code: 1006 });
    expect(states).toEqual([true, false]);

    await vi.advanceTimersByTimeAsync(2000);
    expect(FakeSocket.all).toHaveLength(2);
    // Not "open" again until the new connection really is.
    expect(states).toEqual([true, false]);
    socket(1).emit("open");
    expect(states).toEqual([true, false, true]);
    expect(socket(1).sent).toEqual([{ op: "subscribe", channel: "alerts" }]);

    // A late event of the dead connection changes nothing.
    socket(0).emit("close", { code: 1006 });
    expect(states).toEqual([true, false, true]);
    socket(1).emit("message", { data: JSON.stringify({ type: "event", channel: "alerts", data: 1 }) });
    expect(events).toEqual([1]);
  });

  it("does not reconnect after the token was rejected", async () => {
    const { states, authFail } = open();
    socket(0).emit("close", { code: 1008 });
    await vi.advanceTimersByTimeAsync(10_000);

    expect(authFail).toHaveBeenCalledOnce();
    expect(states).toEqual([false]);
    expect(FakeSocket.all).toHaveLength(1);
  });

  it("stays closed once the screen let it go", async () => {
    const { states, close } = open();
    socket(0).emit("close", { code: 1006 });
    close();
    await vi.advanceTimersByTimeAsync(10_000);

    expect(FakeSocket.all).toHaveLength(1);
    expect(states).toEqual([false]);
  });
});

const account = {
  account_id: "a1",
  account_name: "demo-1",
  mode: "demo",
  emergency_stop: null,
  risk_status: "NORMAL",
} as Account;

const fresh: ShellData = {
  health: "ok",
  checks: null,
  answeredAtMs: 1,
  socket: "open",
  accounts: [account],
  accountsFresh: true,
  alerts: [],
  alertsFresh: true,
};

describe("header after the live channel drops", () => {
  it("says live updates are lost instead of a good link", () => {
    expect(linkChip(fresh)).toEqual({ text: "Зв'язок є", tone: "ok" });
    expect(linkBanner(fresh)).toBeNull();

    const dropped = { ...fresh, socket: "closed" as const };
    expect(linkChip(dropped)).toEqual({ text: "Живі оновлення обірвано", tone: "warn" });
    expect(linkBanner(dropped)).toBe("socket_closed");

    expect(linkChip({ ...fresh, socket: "connecting" }).tone).toBe("plain");
  });

  it("puts a dead or failing backend above the socket state", () => {
    expect(linkBanner({ health: "unreachable", socket: "closed" })).toBe("unreachable");
    expect(linkBanner({ health: "degraded", socket: "open" })).toBe("degraded");
    expect(linkChip({ ...fresh, health: "unreachable" }).tone).toBe("bad");
    expect(linkChip({ ...fresh, health: "degraded" }).tone).toBe("bad");
    expect(linkChip({ ...fresh, health: "unknown" }).tone).toBe("plain");
  });
});

describe("header polling", () => {
  beforeEach(() => vi.useRealTimers());

  const answer = (path: string): Response => {
    if (path === "/system/health") return json({ status: "ok", checks: {} });
    if (path === "/risk/status") return json({ accounts: [account] });
    return json({ alerts: [] });
  };
  const path = (url: string) => new URL(url).pathname;

  function shell() {
    const order = newShellOrder();
    const state = { data: { ...fresh, answeredAtMs: null } as ShellData, unauthorized: 0 };
    const sink = {
      stopped: () => false,
      patch: (part: Partial<ShellData>) => (state.data = { ...state.data, ...part }),
      onUnauthorized: () => (state.unauthorized += 1),
    };
    return { order, state, sink, poll: () => pollShell(SESSION, order, sink) };
  }

  it("marks everything it could not re-read as not fresh", async () => {
    stubFetch((call) => answer(path(call.url)));
    const { state, poll } = shell();
    await poll();
    expect([state.data.health, state.data.accountsFresh, state.data.alertsFresh]).toEqual(["ok", true, true]);
    const answeredAtMs = state.data.answeredAtMs;
    expect(answeredAtMs).not.toBeNull();
    expect(protectionChip(state.data).text).toBe("Emergency Stop: немає");
    expect(criticalChip(state.data).text).toBe("CRITICAL: немає");
    expect(accountClass(account, state.data.accountsFresh)).not.toContain("chip--stale");

    stubFetch(() => Promise.reject(new TypeError("fetch failed")));
    await poll();

    expect(state.data.health).toBe("unreachable");
    expect([state.data.accountsFresh, state.data.alertsFresh]).toEqual([false, false]);
    // The last answer stays on the screen, with the time it was true.
    expect(state.data.accounts).toEqual([account]);
    expect(state.data.answeredAtMs).toBe(answeredAtMs);
    expect(protectionChip(state.data)).toMatchObject({ text: "Emergency Stop: не вдалося перевірити", tone: "warn" });
    expect(criticalChip(state.data)).toEqual({ text: "CRITICAL: не вдалося перевірити", tone: "warn" });
    expect(accountClass(account, state.data.accountsFresh)).toContain("chip--stale");
  });

  it("marks only the source that failed", async () => {
    stubFetch((call) =>
      path(call.url) === "/system/alerts" ? apiError(503, "ALERTS_UNAVAILABLE", "x") : answer(path(call.url)),
    );
    const { state, poll } = shell();
    await poll();

    expect([state.data.accountsFresh, state.data.alertsFresh]).toEqual([true, false]);
    expect(criticalChip(state.data).text).toBe("CRITICAL: не вдалося перевірити");
  });

  it("does not let a slow old answer overwrite a newer failure or a newer live event", async () => {
    const release: (() => void)[] = [];
    stubFetch(
      (call) => new Promise<Response>((resolve) => release.push(() => resolve(answer(path(call.url))))),
    );
    const { order, state, sink, poll } = shell();
    const slow = poll();

    stubFetch(() => Promise.reject(new TypeError("fetch failed")));
    await poll();
    const live = { alert_id: "1", key: "k", text: "t", acknowledged: false, deliveries: 0, occurrences: 1 };
    const part = alertsEvent(order, { alerts: [live] });
    if (part !== null) sink.patch(part);

    for (const resolve of release) resolve();
    await slow;

    expect(state.data.health).toBe("unreachable");
    expect(state.data.accountsFresh).toBe(false);
    expect(state.data.alerts).toEqual([live]);
  });

  it("keeps the last alerts when a live event cannot be read", () => {
    const order = newShellOrder();
    expect(alertsEvent(order, { alerts: [{ alert_id: 1 }] })).toBeNull();
    expect(alertsEvent(order, "junk")).toBeNull();
    expect(order.newest.alerts).toBe(0);
  });

  it("ignores answers after the session is left", async () => {
    stubFetch((call) => answer(path(call.url)));
    const patch = vi.fn();
    await pollShell(SESSION, newShellOrder(), { stopped: () => true, patch, onUnauthorized: vi.fn() });

    expect(patch).not.toHaveBeenCalled();
  });
});

describe("screen data after a failed read", () => {
  const source = () => undefined;

  it("keeps the last answer of the same source and calls it stale", () => {
    const state = afterFailure({ load: source, data: [1], error: null }, source, "впало");

    expect(state.data).toEqual([1]);
    expect(sourceNotice(state.data, state.error)).toBe("stale");
  });

  it("drops the answer of another source and says there is no data", () => {
    const state = afterFailure({ load: source, data: [1], error: null }, () => undefined, "впало");

    expect(state.data).toBeNull();
    expect(sourceNotice(state.data, state.error)).toBe("no_data");
    expect(sourceNotice(null, null)).toBe("loading");
    expect(sourceNotice([], null)).toBeNull();
  });

  it("never keeps «the loop is alive» once it cannot be checked", () => {
    const link = { failed: false, unreachable: false };
    expect(heartbeatState([], link).label).toBe("Цикл живий");

    for (const lost of [
      { ...link, failed: true },
      { ...link, unreachable: true },
    ]) {
      expect(heartbeatState([], lost)).toMatchObject({ stale: true, label: "Не вдалося перевірити, чи живий цикл" });
    }
  });
});
