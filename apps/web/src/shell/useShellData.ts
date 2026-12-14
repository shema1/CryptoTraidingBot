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

export function useShellData(session: Session, onUnauthorized: () => void, tick: number): ShellData {
  const [data, setData] = useState<ShellData>(INITIAL);
  // A slow old answer must not overwrite a newer one (a poll or a socket event).
  const newest = useRef({ health: 0, accounts: 0, alerts: 0 });
  const sequence = useRef(0);

  // Polling; `tick` asks for an immediate reload after a command.
  useEffect(() => {
    let stop = false;

    const read = <T>(
      key: keyof typeof newest.current,
      request: Promise<T>,
      ok: (value: T) => Partial<ShellData>,
      failed: Partial<ShellData>,
    ) => {
      sequence.current += 1;
      const mine = sequence.current;
      const current = () => {
        if (stop || mine < newest.current[key]) return false;
        newest.current[key] = mine;
        return true;
      };
      void request
        .then((value) => {
          if (current()) setData((previous) => ({ ...previous, ...ok(value) }));
        })
        .catch((caught: unknown) => {
          if (!current()) return;
          if (caught instanceof ApiCallError && caught.status === 401) {
            onUnauthorized();
            return;
          }
          setData((previous) => ({ ...previous, ...failed }));
        });
    };

    const load = () => {
      read(
        "health",
        apiHealth(session),
        (body) => ({ health: body.status, checks: body.checks, answeredAtMs: Date.now() }),
        { health: "unreachable", checks: null },
      );
      read(
        "accounts",
        apiGet<Schemas["RiskStatusList"]>(session, "/risk/status"),
        (body) => ({ accounts: body.accounts, accountsFresh: true }),
        { accountsFresh: false },
      );
      read(
        "alerts",
        apiGet<Schemas["AlertsResponse"]>(session, "/system/alerts"),
        (body) => ({ alerts: body.alerts, alertsFresh: true }),
        { alertsFresh: false },
      );
    };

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
        const alerts = readAlerts(payload);
        if (alerts === null) return;
        sequence.current += 1;
        newest.current.alerts = sequence.current;
        setData((previous) => ({ ...previous, alerts, alertsFresh: true }));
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
