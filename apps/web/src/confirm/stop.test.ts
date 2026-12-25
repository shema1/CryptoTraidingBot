// Emergency Stop from the dialog: what goes to the API, what the person is told, what a repeated press does.
import { afterEach, describe, expect, it, vi } from "vitest";

import { REQUEST_TIMEOUT_MS, type ApiCallError } from "../api/client";
import { apiError, hang, json, SESSION, stubFetch } from "../testing/fakeApi";
import { submitOnce } from "./command";
import { sendStop } from "./stop";

afterEach(() => {
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

const allStopped = { started: [{}, {}], failed: [], unattended: [] };

// The dialog's button: the same pieces StopDialog puts together.
function dialog(scope: string) {
  const lock = { current: false };
  const seen = { texts: [] as string[], failures: [] as ApiCallError[] };
  const press = () =>
    submitOnce(lock, () => sendStop(SESSION, scope, "Мій demo"), {
      start: () => undefined,
      done: (text) => seen.texts.push(text),
      failed: (caught) => seen.failures.push(caught as ApiCallError),
      settled: () => undefined,
    });
  return { press, seen };
}

describe("Emergency Stop request", () => {
  it("stops all accounts with one POST and no confirmation headers", async () => {
    const calls = stubFetch(() => json(allStopped));

    const text = await sendStop(SESSION, "all", "all");

    expect(calls).toHaveLength(1);
    expect(calls[0]?.method).toBe("POST");
    expect(calls[0]?.url).toBe("http://127.0.0.1:8000/system/emergency-stop");
    expect(calls[0]?.headers.Authorization).toBe("Bearer test-token");
    expect(calls[0]?.headers["Idempotency-Key"]).toBeTruthy();
    expect(Object.keys(calls[0]?.headers ?? {}).filter((name) => name.startsWith("X-Confirm"))).toEqual([]);
    expect(text).toBe("Зупинку записано для 2 акаунтів.");
  });

  it("says which accounts still need a manual close", async () => {
    stubFetch(() => json({ started: [{}], failed: [{}], unattended: ["a", "b"] }));

    const text = await sendStop(SESSION, "all", "all");

    expect(text).toContain("Не записано: 1.");
    expect(text).toContain("Без задачі протоколу: 2 — закрийте позиції на біржі.");
  });

  it("stops one account by its own path and warns when no process runs it", async () => {
    const calls = stubFetch(() => json({ account_id: "a/1", run_id: "r", unattended: true }));

    const text = await sendStop(SESSION, "a/1", "Мій demo");

    expect(calls[0]?.url).toBe("http://127.0.0.1:8000/system/accounts/a%2F1/emergency-stop");
    expect(text).toContain("Мій demo");
    expect(text).toContain("позиції закрийте на біржі");
  });

  it("is sent once however many times the button is pressed", async () => {
    const calls = stubFetch(() => json(allStopped));
    const { press, seen } = dialog("all");

    await Promise.all([press(), press(), press()]);
    await press();

    expect(calls).toHaveLength(1);
    expect(seen.texts).toHaveLength(1);
  });

  it("reports an API error instead of success and can be sent again", async () => {
    let attempt = 0;
    const calls = stubFetch(() => {
      attempt += 1;
      return attempt === 1 ? apiError(503, "DATABASE_UNAVAILABLE", "База недоступна") : json(allStopped);
    });
    const { press, seen } = dialog("all");

    await press();
    expect(seen.texts).toEqual([]);
    expect(seen.failures.map((error) => error.code)).toEqual(["DATABASE_UNAVAILABLE"]);

    await press();
    expect(seen.texts).toHaveLength(1);
    expect(calls).toHaveLength(2);
    expect(calls[1]?.headers["Idempotency-Key"]).not.toBe(calls[0]?.headers["Idempotency-Key"]);
  });

  it("reports a timeout as an unknown result, not as stopped", async () => {
    vi.useFakeTimers();
    const calls = stubFetch((_call, signal) => hang(signal));
    const { press, seen } = dialog("a1");

    const first = press();
    await press();
    await vi.advanceTimersByTimeAsync(REQUEST_TIMEOUT_MS);
    await first;

    expect(calls).toHaveLength(1);
    expect(seen.texts).toEqual([]);
    expect(seen.failures[0]?.code).toBe("TIMEOUT");
    expect(seen.failures[0]?.message).toContain("Результат команди невідомий");
  });
});
