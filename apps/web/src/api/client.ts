// REST client. The token stays in the caller's memory and is sent only as a Bearer header.
import type { components } from "./schema";

export type Session = {
  token: string;
  port: number;
};

export type Schemas = components["schemas"];

export class ApiCallError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.name = "ApiCallError";
    this.status = status;
    this.code = code;
  }
}

export async function apiSend<T>(
  session: Session,
  method: "POST" | "PUT" | "PATCH" | "DELETE",
  path: string,
  body?: unknown,
  headers?: Record<string, string>,
): Promise<T> {
  const url = `http://127.0.0.1:${session.port}${path}`;
  let response: Response;
  try {
    response = await fetch(url, {
      method,
      headers: {
        Authorization: `Bearer ${session.token}`,
        "Idempotency-Key": crypto.randomUUID(),
        ...(body === undefined ? {} : { "Content-Type": "application/json" }),
        ...headers,
      },
      body: body === undefined ? undefined : JSON.stringify(body),
      cache: "no-store",
    });
  } catch {
    throw new ApiCallError(0, "NETWORK", `API на 127.0.0.1:${session.port} не відповідає`);
  }
  return readOk<T>(response);
}

export async function apiGet<T>(session: Session, path: string): Promise<T> {
  const url = `http://127.0.0.1:${session.port}${path}`;
  let response: Response;
  try {
    response = await fetch(url, {
      headers: { Authorization: `Bearer ${session.token}` },
      cache: "no-store",
    });
  } catch {
    throw new ApiCallError(0, "NETWORK", `API на 127.0.0.1:${session.port} не відповідає`);
  }
  return readOk<T>(response);
}

async function readOk<T>(response: Response): Promise<T> {
  const body = await readBody(response);
  if (!response.ok) {
    throw new ApiCallError(response.status, errorCode(body), errorMessage(body, response.status));
  }
  if (typeof body !== "object" || body === null) {
    throw new ApiCallError(response.status, "BAD_RESPONSE", "Порожня відповідь API");
  }
  return body as T;
}

type Page<U> = { next_cursor: string | null; items: U[] };

export async function apiList<U>(session: Session, path: string): Promise<U[]> {
  const items: U[] = [];
  let cursor: string | null = null;
  const joiner = path.includes("?") ? "&" : "?";
  for (let page = 0; page < 20; page += 1) {
    const suffix: string = cursor === null ? "" : `${joiner}cursor=${encodeURIComponent(cursor)}`;
    const body: Page<U> = await apiGet<Page<U>>(session, `${path}${suffix}`);
    items.push(...body.items);
    if (body.next_cursor === null || body.next_cursor === cursor) return items;
    cursor = body.next_cursor;
  }
  return items;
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

function errorRecord(body: unknown): { code?: unknown; message?: unknown } | undefined {
  if (typeof body !== "object" || body === null || !("error" in body)) return undefined;
  const error = body.error;
  if (typeof error !== "object" || error === null) return undefined;
  return error;
}
