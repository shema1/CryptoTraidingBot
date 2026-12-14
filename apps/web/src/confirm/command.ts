// Commands that the backend may hold for a human confirmation (T6.12, decision 0054).
// The first request never carries X-Confirm-* headers. A 403 CONFIRMATION_REQUIRED opens the dialog
// with details.phrase; the headers go out only from the dialog, in a new request with a new Idempotency-Key.
// The backend decides which commands need the phrase: the screen does not guess by mode.
import { useRef, useState } from "react";

import { ApiCallError, apiSend, confirmationDemand, type Session } from "../api/client";
import { asError, type UiError } from "../errors";
import { useShell } from "../shell/context";
import type { CommandKind } from "../shell/link";

export type ConfirmPrompt = {
  title: string;
  helpId: string;
  // Decides whether the dialog may confirm while the link is bad (shell/link.ts).
  command: CommandKind;
  phrase: string;
  // Lines the screen already got from the API (symbol, model, side, qty). Shown above the phrase.
  facts: readonly string[];
  run: (headers: Record<string, string>) => Promise<void>;
};

export type Command<T> = {
  command: CommandKind;
  method: "POST" | "PUT" | "DELETE";
  path: string;
  body?: unknown;
  title: string;
  helpId: string;
  facts?: readonly string[];
  done: (value: T) => void;
};

export type ConfirmedCommands = {
  // True while a request is in flight or the dialog is open: buttons stay disabled.
  locked: boolean;
  prompt: ConfirmPrompt | null;
  send: <T>(command: Command<T>) => void;
  close: () => void;
};

export function useConfirmedCommands(
  session: Session,
  onUnauthorized: () => void,
  onError: (error: UiError) => void,
): ConfirmedCommands {
  const shell = useShell();
  const [prompt, setPrompt] = useState<ConfirmPrompt | null>(null);
  const [busy, setBusy] = useState(false);
  const inflight = useRef(false);
  const open = useRef(false);

  function send<T>(command: Command<T>) {
    if (inflight.current || open.current) return;
    inflight.current = true;
    setBusy(true);
    const { method, path, body } = command;
    void apiSend<T>(session, method, path, body)
      .then((value) => command.done(value))
      .catch((caught: unknown) => {
        if (caught instanceof ApiCallError && caught.status === 401) {
          onUnauthorized();
          return;
        }
        const demand = caught instanceof ApiCallError ? confirmationDemand(caught) : null;
        if (demand !== null) {
          if (shell.stopIsOpen()) {
            onError(`${command.title}: потрібне підтвердження. Закрийте вікно Emergency Stop і повторіть дію.`);
            return;
          }
          open.current = true;
          setPrompt({
            title: command.title,
            helpId: command.helpId,
            command: command.command,
            phrase: demand.phrase,
            facts: command.facts ?? [],
            run: async (headers) => {
              const value = await apiSend<T>(session, method, path, body, headers);
              command.done(value);
            },
          });
          return;
        }
        onError(asError(caught, "Запит не виконано"));
      })
      .finally(() => {
        inflight.current = false;
        setBusy(false);
      });
  }

  function close() {
    open.current = false;
    setPrompt(null);
  }

  return { locked: busy || prompt !== null, prompt, send, close };
}

export function normalizePhrase(value: string): string {
  return value.trim().split(/\s+/u).filter((part) => part !== "").join(" ");
}
