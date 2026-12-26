import { afterEach, describe, expect, it, vi } from "vitest";

import { ApiCallError, REQUEST_TIMEOUT_MS } from "../api/client";
import { errorHelpId, type UiError } from "../errors";
import { helpEntries } from "../help/resolve";
import { apiError, hang, json, SESSION, stubFetch } from "../testing/fakeApi";
import {
  closePrompt,
  confirmFailure,
  confirmHeaders,
  confirmReady,
  sendCommand,
  submitOnce,
  type Command,
  type CommandGate,
  type CommandHost,
  type ConfirmPrompt,
} from "./command";

afterEach(() => {
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

// What the screen keeps: the state the hook would hold.
function screen(stopIsOpen = false) {
  const gate: CommandGate = { inflight: false, open: false };
  const state = {
    errors: [] as UiError[],
    running: null as string | null,
    prompt: null as ConfirmPrompt | null,
    unauthorized: 0,
  };
  const host: CommandHost = {
    session: SESSION,
    onUnauthorized: () => (state.unauthorized += 1),
    onError: (error) => state.errors.push(error),
    stopIsOpen: () => stopIsOpen,
    setRunning: (title) => (state.running = title),
    setPrompt: (prompt) => (state.prompt = prompt),
  };
  return { gate, host, state };
}

function swap(done: (value: unknown) => void = () => undefined): Command<unknown> {
  return {
    command: "swap_model",
    method: "PUT",
    path: "/bots/b1/pending-model",
    body: { model_version: "v2" },
    title: "Призначити модель v2: BTCUSDT",
    helpId: "action.swap_model",
    facts: ["Символ: BTCUSDT"],
    done,
  };
}

const demandResponse = () =>
  apiError(403, "CONFIRMATION_REQUIRED", "Потрібне підтвердження", {
    phrase: "SWAP LIVE BTCUSDT v2",
    action: "bot.model.swap.live",
  });

describe("a command and its answer", () => {
  it("sends one request without confirmation headers and hands the answer to the screen", async () => {
    const calls = stubFetch(() => json({ id: "b1" }));
    const done = vi.fn();
    const { gate, host, state } = screen();

    const sent = sendCommand(gate, host, swap(done));
    expect(state.running).toBe("Призначити модель v2: BTCUSDT");
    await sent;

    expect(calls).toHaveLength(1);
    expect(calls[0]?.method).toBe("PUT");
    expect(calls[0]?.url).toBe("http://127.0.0.1:8000/bots/b1/pending-model");
    expect(calls[0]?.body).toEqual({ model_version: "v2" });
    expect(calls[0]?.headers["Idempotency-Key"]).toBeTruthy();
    expect(Object.keys(calls[0]?.headers ?? {}).filter((name) => name.startsWith("X-Confirm"))).toEqual([]);
    expect(done).toHaveBeenCalledExactlyOnceWith({ id: "b1" });
    expect(state.errors).toEqual([]);
    expect(state.running).toBeNull();
  });

  it("shows the backend's refusal and never reports it as done", async () => {
    stubFetch(() => apiError(409, "COMMAND_REFUSED", "Модель не придатна: model_market_differs"));
    const done = vi.fn();
    const { gate, host, state } = screen();

    await sendCommand(gate, host, swap(done));

    expect(done).not.toHaveBeenCalled();
    expect(state.errors).toHaveLength(1);
    const error = state.errors[0] as ApiCallError;
    expect(error).toBeInstanceOf(ApiCallError);
    expect([error.status, error.code, error.message]).toEqual([
      409,
      "COMMAND_REFUSED",
      "Модель не придатна: model_market_differs",
    ]);
    // The banner has a plain-language text for this code.
    expect(helpEntries[errorHelpId(error.code) ?? ""]?.short).toBeTruthy();
    expect(state.running).toBeNull();
    expect(gate.inflight).toBe(false);
  });

  it("says the result is unknown after a timeout and sends nothing on a repeated press meanwhile", async () => {
    vi.useFakeTimers();
    const calls = stubFetch((_call, signal) => hang(signal));
    const done = vi.fn();
    const { gate, host, state } = screen();

    const sent = sendCommand(gate, host, swap(done));
    await sendCommand(gate, host, swap(done));
    expect(calls).toHaveLength(1);

    await vi.advanceTimersByTimeAsync(REQUEST_TIMEOUT_MS - 1);
    expect(state.errors).toEqual([]);
    await vi.advanceTimersByTimeAsync(1);
    await sent;

    const error = state.errors[0] as ApiCallError;
    expect(error.code).toBe("TIMEOUT");
    expect(error.message).toContain("Результат команди невідомий");
    expect(done).not.toHaveBeenCalled();
    expect(calls).toHaveLength(1);
    expect(state.running).toBeNull();
  });

  it("reports an unreachable backend as a failure, and the button works again", async () => {
    const calls = stubFetch(() => Promise.reject(new TypeError("fetch failed")));
    const { gate, host, state } = screen();

    await sendCommand(gate, host, swap());
    await sendCommand(gate, host, swap());

    expect((state.errors[0] as ApiCallError).code).toBe("NETWORK");
    expect(calls).toHaveLength(2);
  });

  it("leaves the session on 401 instead of showing a command error", async () => {
    stubFetch(() => apiError(401, "AUTH_INVALID", "Токен не підходить"));
    const { gate, host, state } = screen();

    await sendCommand(gate, host, swap());

    expect(state.unauthorized).toBe(1);
    expect(state.errors).toEqual([]);
  });
});

describe("a command the backend holds for confirmation", () => {
  it("opens the dialog, runs nothing and ignores presses until the dialog is closed", async () => {
    const calls = stubFetch(demandResponse);
    const done = vi.fn();
    const { gate, host, state } = screen();

    await sendCommand(gate, host, swap(done));

    expect(done).not.toHaveBeenCalled();
    expect(state.errors).toEqual([]);
    expect(state.prompt?.phrase).toBe("SWAP LIVE BTCUSDT v2");
    expect(state.prompt?.command).toBe("swap_model");
    expect(state.prompt?.facts).toEqual(["Символ: BTCUSDT"]);

    await sendCommand(gate, host, swap(done));
    expect(calls).toHaveLength(1);

    closePrompt(gate, host);
    expect(state.prompt).toBeNull();
    expect(calls).toHaveLength(1);
    await sendCommand(gate, host, swap(done));
    expect(calls).toHaveLength(2);
  });

  it("sends the confirmation headers only from the dialog, as a new request with the same content", async () => {
    const calls = stubFetch((call) => (call.headers["X-Confirm-Token"] === undefined ? demandResponse() : json({})));
    const done = vi.fn();
    const { gate, host, state } = screen();
    await sendCommand(gate, host, swap(done));

    await state.prompt?.run(confirmHeaders("SWAP LIVE BTCUSDT v2", "confirm-token"));

    expect(calls).toHaveLength(2);
    expect(calls[1]?.url).toBe(calls[0]?.url);
    expect(calls[1]?.method).toBe("PUT");
    expect(calls[1]?.body).toEqual(calls[0]?.body);
    expect(calls[1]?.headers["X-Confirm-Token"]).toBe("confirm-token");
    expect(calls[1]?.headers["X-Confirm-Phrase"]).toBe("SWAP%20LIVE%20BTCUSDT%20v2");
    expect(calls[1]?.headers["Idempotency-Key"]).not.toBe(calls[0]?.headers["Idempotency-Key"]);
    expect(done).toHaveBeenCalledOnce();
  });

  it("does not report success when the confirmed request is refused", async () => {
    stubFetch((call) =>
      call.headers["X-Confirm-Token"] === undefined
        ? demandResponse()
        : apiError(403, "CONFIRMATION_INVALID", "Підтвердження не прийнято"),
    );
    const done = vi.fn();
    const { gate, host, state } = screen();
    await sendCommand(gate, host, swap(done));

    const run = state.prompt?.run(confirmHeaders("SWAP LIVE BTCUSDT v2", "wrong")) ?? Promise.resolve();

    await expect(run).rejects.toMatchObject({ code: "CONFIRMATION_INVALID" });
    expect(done).not.toHaveBeenCalled();
  });

  it("does not open over the Emergency Stop dialog", async () => {
    stubFetch(demandResponse);
    const { gate, host, state } = screen(true);

    await sendCommand(gate, host, swap());

    expect(state.prompt).toBeNull();
    expect(gate.open).toBe(false);
    expect(state.errors).toEqual([
      "Призначити модель v2: BTCUSDT: потрібне підтвердження. Закрийте вікно Emergency Stop і повторіть дію.",
    ]);
  });
});

describe("the confirmation dialog", () => {
  const ready = { typed: "RELEASE HALT demo", phrase: "RELEASE HALT demo", token: "t", pending: false, allowed: true };

  it("enables the button only for the exact phrase, a token, no request in flight and a good link", () => {
    expect(confirmReady(ready)).toBe(true);
    expect(confirmReady({ ...ready, typed: "  RELEASE   HALT demo " })).toBe(true);
    expect(confirmReady({ ...ready, typed: "" })).toBe(false);
    expect(confirmReady({ ...ready, typed: "release halt demo" })).toBe(false);
    expect(confirmReady({ ...ready, typed: "RELEASE HALT dem" })).toBe(false);
    expect(confirmReady({ ...ready, token: "   " })).toBe(false);
    expect(confirmReady({ ...ready, pending: true })).toBe(false);
    expect(confirmReady({ ...ready, allowed: false })).toBe(false);
  });

  it("sends the token trimmed and the phrase percent-encoded", () => {
    expect(confirmHeaders(" LOOSEN  RISK Мій ", "  secret ")).toEqual({
      "X-Confirm-Token": "secret",
      "X-Confirm-Phrase": encodeURIComponent("LOOSEN RISK Мій"),
    });
  });

  it("asks for a new phrase when the state changed, and shows any other failure", () => {
    const demand = (phrase: string) => new ApiCallError(403, "CONFIRMATION_REQUIRED", "x", { phrase });
    expect(confirmFailure(demand("SWAP LIVE BTCUSDT v3"), "SWAP LIVE BTCUSDT v2")).toEqual({
      kind: "new_phrase",
      phrase: "SWAP LIVE BTCUSDT v3",
      fields: [],
    });
    const same = demand("SWAP LIVE BTCUSDT v2");
    expect(confirmFailure(same, "SWAP LIVE BTCUSDT v2")).toEqual({ kind: "error", error: same });
    const locked = new ApiCallError(429, "CONFIRMATION_LOCKED", "x");
    expect(confirmFailure(locked, "p")).toEqual({ kind: "error", error: locked });
    expect(confirmFailure(new Error("boom"), "p")).toEqual({ kind: "error", error: "Запит не виконано" });
    expect(confirmFailure(new ApiCallError(401, "AUTH_INVALID", "x"), "p")).toEqual({ kind: "unauthorized" });
  });

  it("asks again when the saved limits became unreadable behind an open dialog", () => {
    const demand = new ApiCallError(403, "CONFIRMATION_REQUIRED", "x", {
      phrase: "LOOSEN RISK a",
      reason: "risk_previous_unreadable",
      loosened_fields: ["max_leverage"],
    });
    expect(confirmFailure(demand, "LOOSEN RISK a")).toEqual({ kind: "unreadable", fields: ["max_leverage"] });
    expect(confirmFailure(demand, "LOOSEN RISK a", true)).toEqual({ kind: "error", error: demand });
  });

  it("sends once per press burst; a failure unlocks a retry, a success does not", async () => {
    const lock = { current: false };
    const handlers = { start: vi.fn(), done: vi.fn(), failed: vi.fn(), settled: vi.fn() };
    let fail = true;
    const send = vi.fn(() => (fail ? Promise.reject(new Error("503")) : Promise.resolve("ok")));

    const first = submitOnce(lock, send, handlers);
    await submitOnce(lock, send, handlers);
    await first;
    expect(send).toHaveBeenCalledTimes(1);
    expect(handlers.start).toHaveBeenCalledTimes(1);
    expect(handlers.failed).toHaveBeenCalledTimes(1);
    expect(handlers.done).not.toHaveBeenCalled();

    fail = false;
    await submitOnce(lock, send, handlers);
    await submitOnce(lock, send, handlers);
    expect(send).toHaveBeenCalledTimes(2);
    expect(handlers.done).toHaveBeenCalledExactlyOnceWith("ok");
    expect(handlers.settled).toHaveBeenCalledTimes(2);
  });
});
