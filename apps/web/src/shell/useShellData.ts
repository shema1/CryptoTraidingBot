// Header data: backend health, the live socket, accounts with their protection state and CRITICAL alerts.
// "fresh: false" means the last answer failed: the header then says it could not check, never "all fine".
import { useEffect, useRef, useState } from "react";

import { ApiCallError, apiGet, apiHealth, type Schemas, type Session } from "../api/client";
import { openUiSocket } from "../api/socket";
import type { Health, SocketState } from "./link";

export type Account = Schemas["RiskStatusOut"];
export type Alert = Schemas["AlertItem"];

export type ShellData = {
  health: Health;
  checks: Schemas["HealthChecks"] | null;
  // Device time of the last answer from the backend.
  answeredAtMs: number | null;
  socket: SocketState;
  accounts: Account[] | null;
  accountsFresh: boolean;
  alerts: Alert[] | null;
  alertsFresh: boolean;
};

const POLL_MS = 5_000;

const INITIAL: ShellData = {
  health: "unknown",
  checks: null,
  answeredAtMs: null,
  socket: "connecting",
  accounts: null,
  accountsFresh: false,
  alerts: null,
  alertsFresh: false,
};

// A slow old answer must not overwrite a newer one (a poll or a socket event).
export type ShellOrder = { sequence: number; newest: { health: number; accounts: number; alerts: number } };

export function newShellOrder(): ShellOrder {
  return { sequence: 0, newest: { health: 0, accounts: 0, alerts: 0 } };
}

type PollSink = {
  stopped: () => boolean;
  patch: (part: Partial<ShellData>) => void;
  onUnauthorized: () => void;
};

// One round of the three header reads. A failed read marks its part as not fresh; what it showed stays.
export function pollShell(session: Session, order: ShellOrder, sink: PollSink): Promise<void> {
  const read = <T>(
    key: keyof ShellOrder["newest"],
    request: Promise<T>,
    ok: (value: T) => Partial<ShellData>,
    failed: Partial<ShellData>,
  ) => {
    order.sequence += 1;
    const mine = order.sequence;
    const current = () => {
      if (sink.stopped() || mine < order.newest[key]) return false;
      order.newest[key] = mine;
      return true;
    };
    return request
      .then((value) => {
        if (current()) sink.patch(ok(value));
      })
      .catch((caught: unknown) => {
        if (!current()) return;
        if (caught instanceof ApiCallError && caught.status === 401) {
          sink.onUnauthorized();
          return;
        }
        sink.patch(failed);
      });
  };

  const health = read(
    "health",
    apiHealth(session),
    (body) => ({ health: body.status, checks: body.checks, answeredAtMs: Date.now() }),
    { health: "unreachable", checks: null },
  );
  const accounts = read(
    "accounts",
    apiGet<Schemas["RiskStatusList"]>(session, "/risk/status"),
    (body) => ({ accounts: body.accounts, accountsFresh: true }),
    { accountsFresh: false },
  );
  const alerts = read(
    "alerts",
    apiGet<Schemas["AlertsResponse"]>(session, "/system/alerts"),
    (body) => ({ alerts: body.alerts, alertsFresh: true }),
    { alertsFresh: false },
  );
  return Promise.all([health, accounts, alerts]).then(() => undefined);
}

// A live `alerts` event; `null` for a payload that cannot be read (the last known list stays).
export function alertsEvent(order: ShellOrder, payload: unknown): Partial<ShellData> | null {
  const alerts = readAlerts(payload);
  if (alerts === null) return null;
  order.sequence += 1;
  order.newest.alerts = order.sequence;
  return { alerts, alertsFresh: true };
}

export function useShellData(session: Session, onUnauthorized: () => void, tick: number): ShellData {
  const [data, setData] = useState<ShellData>(INITIAL);
  const order = useRef(newShellOrder());

  // Polling; `tick` asks for an immediate reload after a command.
  useEffect(() => {
    let stop = false;

    const load = () =>
      void pollShell(session, order.current, {
        stopped: () => stop,
        patch: (part) => setData((previous) => ({ ...previous, ...part })),
        onUnauthorized,
      });

    load();
    const timer = window.setInterval(load, POLL_MS);
    return () => {
      stop = true;
      window.clearInterval(timer);
    };
  }, [session, onUnauthorized, tick]);

  // One socket for the life of the session: its state is the "live updates" half of the link.
  useEffect(() => {
    let stop = false;
    const close = openUiSocket(
      session,
      ["alerts"],
      (channel, payload) => {
        if (channel !== "alerts") return;
        const part = alertsEvent(order.current, payload);
        if (part !== null) setData((previous) => ({ ...previous, ...part }));
      },
      () => {
        if (!stop) onUnauthorized();
      },
      (open) => {
        if (!stop) setData((previous) => ({ ...previous, socket: open ? "open" : "closed" }));
      },
    );
    return () => {
      stop = true;
      close();
    };
  }, [session, onUnauthorized]);

  return data;
}

export function readAlerts(data: unknown): Alert[] | null {
  if (!isRecord(data) || !Array.isArray(data.alerts)) return null;
  const rows: Alert[] = [];
  for (const item of data.alerts) {
    if (!isAlert(item)) return null;
    rows.push(item);
  }
  return rows;
}

function isAlert(value: unknown): value is Alert {
  return (
    isRecord(value) &&
    typeof value.alert_id === "string" &&
    typeof value.key === "string" &&
    typeof value.text === "string" &&
    typeof value.acknowledged === "boolean" &&
    typeof value.deliveries === "number" &&
    typeof value.occurrences === "number"
  );
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
