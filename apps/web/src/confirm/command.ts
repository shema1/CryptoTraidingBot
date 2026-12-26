// Commands that the backend may hold for a human confirmation (T6.12, decision 0054); every screen with such a
// command uses this module (T6.16).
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
  // Risk limits the backend names as loosened.
  fields: readonly string[];
  // The backend could not read the previous limits: the dialog must not say that fields «become riskier».
  previousUnreadable: boolean;
  // Shown with the facts, but only when `previousUnreadable`.
  unreadableFacts: readonly string[];
  run: (headers: Record<string, string>) => Promise<void>;
};

export type Command<T> = {
  command: CommandKind;
  method: "POST" | "PUT" | "DELETE";
  path: string;
  body?: unknown;
  title: string;
  // Heading of the dialog when the confirmed thing is narrower than the command ("save" → "loosen").
  confirmTitle?: string;
  helpId: string;
  facts?: readonly string[];
  unreadableFacts?: readonly string[];
  done: (value: T) => void;
};

export type ConfirmedCommands = {
  // True while a request is in flight or the dialog is open: buttons stay disabled.
  locked: boolean;
  // Title of the command on its way: the screen says what it is waiting for.
  running: string | null;
  prompt: ConfirmPrompt | null;
  send: <T>(command: Command<T>) => void;
  close: () => void;
};

// One command at a time per screen: a request in flight or an open dialog ignores a repeated press.
export type CommandGate = { inflight: boolean; open: boolean };

export type CommandHost = {
  session: Session;
  onUnauthorized: () => void;
  onError: (error: UiError) => void;
  stopIsOpen: () => boolean;
  setRunning: (title: string | null) => void;
  setPrompt: (prompt: ConfirmPrompt | null) => void;
};

export function sendCommand<T>(gate: CommandGate, host: CommandHost, command: Command<T>): Promise<void> {
  if (gate.inflight || gate.open) return Promise.resolve();
  gate.inflight = true;
  host.setRunning(command.title);
  const { method, path, body } = command;
  return apiSend<T>(host.session, method, path, body)
    .then((value) => command.done(value))
    .catch((caught: unknown) => {
      if (caught instanceof ApiCallError && caught.status === 401) {
        host.onUnauthorized();
        return;
      }
      const demand = caught instanceof ApiCallError ? confirmationDemand(caught) : null;
      if (demand !== null) {
        if (host.stopIsOpen()) {
          host.onError(`${command.title}: потрібне підтвердження. Закрийте вікно Emergency Stop і повторіть дію.`);
          return;
        }
        gate.open = true;
        host.setPrompt({
          // Nothing was compared, so the narrower «loosen» heading would be a guess.
          title: demand.previousUnreadable ? command.title : (command.confirmTitle ?? command.title),
          helpId: command.helpId,
          command: command.command,
          phrase: demand.phrase,
          facts: command.facts ?? [],
          fields: demand.fields,
          previousUnreadable: demand.previousUnreadable,
          unreadableFacts: command.unreadableFacts ?? [],
          run: async (headers) => {
            const value = await apiSend<T>(host.session, method, path, body, headers);
            command.done(value);
          },
        });
        return;
      }
      host.onError(asError(caught, "Запит не виконано"));
    })
    .finally(() => {
      gate.inflight = false;
      host.setRunning(null);
    });
}

export function closePrompt(gate: CommandGate, host: Pick<CommandHost, "setPrompt">): void {
  gate.open = false;
  host.setPrompt(null);
}

export function useConfirmedCommands(
  session: Session,
  onUnauthorized: () => void,
  onError: (error: UiError) => void,
): ConfirmedCommands {
  const shell = useShell();
  const [prompt, setPrompt] = useState<ConfirmPrompt | null>(null);
  const [running, setRunning] = useState<string | null>(null);
  const gate = useRef<CommandGate>({ inflight: false, open: false });
  const host: CommandHost = {
    session,
    onUnauthorized,
    onError,
    stopIsOpen: shell.stopIsOpen,
    setRunning,
    setPrompt,
  };

  function send<T>(command: Command<T>) {
    void sendCommand(gate.current, host, command);
  }

  function close() {
    closePrompt(gate.current, host);
  }

  return { locked: running !== null || prompt !== null, running, prompt, send, close };
}

export function normalizePhrase(value: string): string {
  return value.trim().split(/\s+/u).filter((part) => part !== "").join(" ");
}

// The dialog's button: the typed phrase matches, a token is there, nothing is in flight, the link allows it.
export function confirmReady(input: {
  typed: string;
  phrase: string;
  token: string;
  pending: boolean;
  allowed: boolean;
}): boolean {
  return (
    normalizePhrase(input.typed) === normalizePhrase(input.phrase) &&
    input.token.trim() !== "" &&
    !input.pending &&
    input.allowed
  );
}

export function confirmHeaders(typed: string, token: string): Record<string, string> {
  return {
    "X-Confirm-Token": token.trim(),
    "X-Confirm-Phrase": encodeURIComponent(normalizePhrase(typed)),
  };
}

export type ConfirmFailure =
  | { kind: "unauthorized" }
  // The bot changed between the two requests: the backend names the phrase for its fresh state.
  | { kind: "new_phrase"; phrase: string; fields: readonly string[] }
  // The saved limits became unreadable after the dialog opened: the phrase is the same, the meaning is not.
  | { kind: "unreadable"; fields: readonly string[] }
  | { kind: "error"; error: UiError };

export function confirmFailure(caught: unknown, shownPhrase: string, shownUnreadable = false): ConfirmFailure {
  if (caught instanceof ApiCallError && caught.status === 401) return { kind: "unauthorized" };
  const demand = caught instanceof ApiCallError ? confirmationDemand(caught) : null;
  if (demand !== null && normalizePhrase(demand.phrase) !== normalizePhrase(shownPhrase)) {
    return { kind: "new_phrase", phrase: demand.phrase, fields: demand.fields };
  }
  if (demand !== null && demand.previousUnreadable && !shownUnreadable) {
    return { kind: "unreadable", fields: demand.fields };
  }
  return { kind: "error", error: asError(caught, "Запит не виконано") };
}

// One request per dialog: a second press while it runs does nothing. A failure releases the lock for a retry;
// after a success it stays closed, the dialog goes away.
export function submitOnce<T>(
  lock: { current: boolean },
  send: () => Promise<T>,
  handlers: {
    start: () => void;
    done: (value: T) => void;
    failed: (caught: unknown) => void;
    settled: () => void;
  },
): Promise<void> {
  if (lock.current) return Promise.resolve();
  lock.current = true;
  handlers.start();
  return send()
    .then(handlers.done)
    .catch((caught: unknown) => {
      lock.current = false;
      handlers.failed(caught);
    })
    .finally(handlers.settled);
}
