// Browser WebSocket. The token is a subprotocol, never a query parameter (TZ §14, T6.3).
import type { Session } from "./client";

const PROTOCOL = "tb.v1";
const AUTH_PREFIX = "tb.token.";
const AUTH_CLOSE = 1008;

export function tokenProtocol(token: string): string {
  const bytes = new TextEncoder().encode(token);
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  const encoded = btoa(binary).replaceAll("+", "-").replaceAll("/", "_").replace(/=+$/u, "");
  return `${AUTH_PREFIX}${encoded}`;
}

export function openUiSocket(
  session: Session,
  channels: readonly string[],
  onEvent: (channel: string, data: unknown) => void,
  onAuthFail: () => void,
  // Whether live updates flow right now; the shell shows it and gates risk-raising commands on it.
  onState?: (open: boolean) => void,
): () => void {
  let socket: WebSocket | null = null;
  let closed = false;
  let timer = 0;

  const connect = () => {
    if (closed) return;
    const next = new WebSocket(`ws://127.0.0.1:${session.port}/ws`, [PROTOCOL, tokenProtocol(session.token)]);
    socket = next;
    next.addEventListener("open", () => {
      if (socket !== next) return;
      onState?.(true);
      for (const channel of channels) {
        next.send(JSON.stringify({ op: "subscribe", channel }));
      }
    });
    next.addEventListener("message", (event) => {
      if (typeof event.data !== "string") return;
      const parsed = readEvent(event.data);
      if (parsed !== null) onEvent(parsed.channel, parsed.data);
    });
    next.addEventListener("close", (event) => {
      if (closed || socket !== next) return;
      onState?.(false);
      if (event.code === AUTH_CLOSE) {
        onAuthFail();
        return;
      }
      timer = window.setTimeout(connect, 2000);
    });
  };

  connect();
  return () => {
    closed = true;
    window.clearTimeout(timer);
    socket?.close();
    socket = null;
  };
}

function readEvent(raw: string): { channel: string; data: unknown } | null {
  let body: unknown;
  try {
    body = JSON.parse(raw) as unknown;
  } catch {
    return null;
  }
  if (typeof body !== "object" || body === null) return null;
  if (!("type" in body) || body.type !== "event") return null;
  if (!("channel" in body) || typeof body.channel !== "string") return null;
  return { channel: body.channel, data: "data" in body ? body.data : null };
}
