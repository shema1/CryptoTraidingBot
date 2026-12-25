// Test helper: a fake `fetch` at the API boundary. Only `*.test.ts` files import it.
import { vi } from "vitest";

export type Call = {
  url: string;
  method: string;
  headers: Record<string, string>;
  body: unknown;
};

export type Handler = (call: Call, signal: AbortSignal) => Response | Promise<Response>;

export const SESSION = { token: "test-token", port: 8000 };

// Returns the list of requests; it grows as the code under test sends them.
export function stubFetch(handler: Handler): Call[] {
  const calls: Call[] = [];
  vi.stubGlobal("fetch", (url: string, init: RequestInit) => {
    const call: Call = {
      url,
      method: init.method ?? "GET",
      headers: { ...(init.headers as Record<string, string>) },
      body: typeof init.body === "string" ? (JSON.parse(init.body) as unknown) : undefined,
    };
    calls.push(call);
    return new Promise<Response>((resolve) => resolve(handler(call, init.signal as AbortSignal)));
  });
  return calls;
}

export function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status });
}

export function apiError(status: number, code: string, message: string, details: unknown = null): Response {
  return json({ error: { code, message, details } }, status);
}

// A server that never answers: the request ends only when the client aborts it.
export function hang(signal: AbortSignal): Promise<Response> {
  return new Promise((_resolve, reject) => {
    signal.addEventListener("abort", () => reject(new Error("aborted")));
  });
}
