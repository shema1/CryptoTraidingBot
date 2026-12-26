// REST client. The token stays in the caller's memory and is sent only as a Bearer header.
import type { components } from "./schema";

export type Session = {
  token: string;
  port: number;
};

export type Schemas = components["schemas"];

// Codes the client raises itself; the rest come from the API (`Schemas["ErrorCode"]`).
export type ClientErrorCode = "NETWORK" | "TIMEOUT" | "BAD_RESPONSE" | "HTTP";

export class ApiCallError extends Error {
  readonly status: number;
  readonly code: string;
  readonly details: unknown;

  constructor(status: number, code: string, message: string, details: unknown = null) {
    super(message);
    this.name = "ApiCallError";
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

export type ConfirmationDemand = {
  phrase: string;
  fields: readonly string[];
  // The saved limits cannot be read: `fields` are all of them, and nothing was compared (decision 0079).
  previousUnreadable: boolean;
};

// The backend is the authority: a loosening or an exit returns this instead of running.
export function confirmationDemand(error: ApiCallError): ConfirmationDemand | null {
  if (error.status !== 403 || error.code !== "CONFIRMATION_REQUIRED" || !isRecord(error.details)) return null;
  const phrase = error.details.phrase;
  if (typeof phrase !== "string" || phrase.trim() === "") return null;
  const raw = error.details.loosened_fields;
  const fields = Array.isArray(raw) ? raw.filter((item): item is string => typeof item === "string") : [];
  return { phrase, fields, previousUnreadable: error.details.reason === "risk_previous_unreadable" };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

// A hung request must not freeze the screen: after this many ms the UI stops waiting.
// The server is not cancelled by this (pure ASGI middleware), so a command may still finish there.
export const REQUEST_TIMEOUT_MS = 30_000;

export async function apiSend<T>(
  session: Session,
  method: "POST" | "PUT" | "PATCH" | "DELETE",
  path: string,
  body?: unknown,
  headers?: Record<string, string>,
  timeoutMs: number = REQUEST_TIMEOUT_MS,
): Promise<T> {
  return request<T>(
    session,
    path,
    {
      method,
      headers: {
        Authorization: `Bearer ${session.token}`,
        "Idempotency-Key": crypto.randomUUID(),
        ...(body === undefined ? {} : { "Content-Type": "application/json" }),
        ...headers,
      },
      body: body === undefined ? undefined : JSON.stringify(body),
      cache: "no-store",
    },
    timeoutMs,
    true,
  );
}

export async function apiGet<T>(session: Session, path: string, timeoutMs: number = REQUEST_TIMEOUT_MS): Promise<T> {
  return request<T>(
    session,
    path,
    { headers: { Authorization: `Bearer ${session.token}` }, cache: "no-store" },
    timeoutMs,
    false,
  );
}

export const HEALTH_TIMEOUT_MS = 5_000;

// A degraded process answers 503 with the same body as a healthy one: that is a state, not a failed request.
export async function apiHealth(session: Session): Promise<Schemas["HealthResponse"]> {
  return request<Schemas["HealthResponse"]>(
    session,
    "/system/health",
    { headers: { Authorization: `Bearer ${session.token}` }, cache: "no-store" },
    HEALTH_TIMEOUT_MS,
    false,
    (status, body) => status === 503 && isRecord(body) && body.status === "degraded" && isRecord(body.checks),
  );
}

async function request<T>(
  session: Session,
  path: string,
  init: RequestInit,
  timeoutMs: number,
  command: boolean,
  accept?: Accept,
): Promise<T> {
  const url = `http://127.0.0.1:${session.port}${path}`;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    let response: Response;
    try {
      response = await fetch(url, { ...init, signal: controller.signal });
    } catch {
      if (controller.signal.aborted) throw timeoutError(timeoutMs, command);
      throw new ApiCallError(0, "NETWORK", `API на 127.0.0.1:${session.port} не відповідає`);
    }
    try {
      return await readOk<T>(response, accept);
    } catch (caught) {
      // The body read was cut by the timer (an HTTP error from the API is an ApiCallError and passes through).
      if (controller.signal.aborted && !(caught instanceof ApiCallError)) {
        throw timeoutError(timeoutMs, command);
      }
      throw caught;
    }
  } finally {
    clearTimeout(timer);
  }
}

function timeoutError(timeoutMs: number, command: boolean): ApiCallError {
  const seconds = Math.round(timeoutMs / 1000);
  const message = command
    ? `API не відповів за ${seconds} с. Результат команди невідомий: перевірте стан, перш ніж повторювати.`
    : `API не відповів за ${seconds} с`;
  return new ApiCallError(0, "TIMEOUT", message);
}

// Which non-2xx answers still carry a normal body.
type Accept = (status: number, body: unknown) => boolean;

async function readOk<T>(response: Response, accept?: Accept): Promise<T> {
  const body = await readBody(response);
  if (!response.ok && accept?.(response.status, body) !== true) {
    throw new ApiCallError(response.status, errorCode(body), errorMessage(body, response.status), errorDetails(body));
  }
  if (typeof body !== "object" || body === null) {
    throw new ApiCallError(response.status, "BAD_RESPONSE", "Порожня відповідь API");
  }
  return body as T;
}

type Page<U> = { next_cursor: string | null; items: U[] };

// `truncated`: the server still had pages when the client stopped. A screen must say so (fail-closed, M5).
export type Listing<U> = { items: U[]; truncated: boolean };

const MAX_PAGES = 20;

export async function apiList<U>(session: Session, path: string): Promise<Listing<U>> {
  const items: U[] = [];
  let cursor: string | null = null;
  const joiner = path.includes("?") ? "&" : "?";
  for (let page = 0; page < MAX_PAGES; page += 1) {
    const suffix: string = cursor === null ? "" : `${joiner}cursor=${encodeURIComponent(cursor)}`;
    const body: Page<U> = await apiGet<Page<U>>(session, `${path}${suffix}`);
    items.push(...body.items);
    if (body.next_cursor === null) return { items, truncated: false };
    if (body.next_cursor === cursor) break;
    cursor = body.next_cursor;
  }
  return { items, truncated: true };
}

async function readBody(response: Response): Promise<unknown> {
  const text = await response.text();
  if (text === "") return null;
  try {
    return JSON.parse(text) as unknown;
  } catch {
    throw new ApiCallError(response.status, "BAD_RESPONSE", "Відповідь API не JSON");
  }
}

function errorCode(body: unknown): string {
  const error = errorRecord(body);
  return typeof error?.code === "string" ? error.code : "HTTP";
}

function errorMessage(body: unknown, status: number): string {
  const error = errorRecord(body);
  if (typeof error?.message === "string" && error.message !== "") return error.message;
  if (status === 401) return "Токен не підходить";
  return `Помилка API (${status})`;
}

function errorDetails(body: unknown): unknown {
  const error = errorRecord(body);
  if (error === undefined || !("details" in error)) return null;
  return error.details ?? null;
}

function errorRecord(body: unknown): { code?: unknown; message?: unknown; details?: unknown } | undefined {
  if (typeof body !== "object" || body === null || !("error" in body)) return undefined;
  const error = body.error;
  if (typeof error !== "object" || error === null) return undefined;
  return error;
}
