import { useEffect, useId, useRef, useState, type KeyboardEvent as ReactKeyboardEvent } from "react";

import { ApiCallError, apiSend, type Schemas, type Session } from "../api/client";
import { asError, type UiError } from "../errors";
import { FieldHelp } from "../help/FieldHelp";
import { ErrorBanner } from "../ui/ErrorBanner";

type Card = Schemas["ModelCard"];

// APPROVE MODEL <version>: the person types the phrase and the confirmation token; the API checks both (T6.9).
// Used by the model card and by the research page (T6.13).
export function ApproveModelDialog({
  session,
  version,
  onClose,
  onDone,
  onError,
}: {
  session: Session;
  version: string;
  onClose: () => void;
  onDone: (card: Card) => void;
  onError: (caught: unknown) => void;
}) {
  const titleId = useId();
  const phraseRef = useRef<HTMLInputElement>(null);
  const sent = useRef(false);
  const [typed, setTyped] = useState("");
  const [token, setToken] = useState("");
  const [busy, setBusy] = useState(false);
  const [localError, setLocalError] = useState<UiError | null>(null);
  // The person types the phrase themselves, as in the other confirmation dialogs (the API checks it again).
  const phrase = normalizePhrase(`APPROVE MODEL ${version}`);
  const ready = normalizePhrase(typed) === phrase && token.trim() !== "" && !busy;

  useEffect(() => {
    phraseRef.current?.focus();
  }, []);

  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.key !== "Escape" || busy) return;
      event.preventDefault();
      onClose();
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [onClose, busy]);

  const submit = () => {
    if (!ready || sent.current) return;
    sent.current = true;
    setBusy(true);
    setLocalError(null);
    void apiSend<Card>(session, "POST", `/models/${encodeURIComponent(version)}/approve`, undefined, {
      "X-Confirm-Token": token.trim(),
      "X-Confirm-Phrase": encodeURIComponent(normalizePhrase(typed)),
    })
      .then(onDone)
      .catch((caught: unknown) => {
        if (caught instanceof ApiCallError && caught.status === 401) {
          onError(caught);
          return;
        }
        setLocalError(asError(caught, "Запит не виконано"));
      })
      .finally(() => {
        sent.current = false;
        setToken("");
        setBusy(false);
      });
  };
  const onEnter = (event: ReactKeyboardEvent<HTMLInputElement>) => {
    if (event.key !== "Enter") return;
    event.preventDefault();
    submit();
  };
  return (
    <div
      className="dialog-back"
      role="presentation"
      onClick={() => {
        if (!busy) onClose();
      }}
    >
      <div
        className="dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        onClick={(event) => event.stopPropagation()}
      >
        <h2 id={titleId}>
          Затвердити модель <FieldHelp id="action.approve_model" />
        </h2>
        <ErrorBanner error={localError} />
        <p>
          Введіть фразу точно: <strong>{phrase}</strong>
        </p>
        <label>
          Фраза
          <input
            ref={phraseRef}
            type="text"
            autoComplete="off"
            spellCheck={false}
            value={typed}
            onChange={(event) => setTyped(event.target.value)}
            onKeyDown={onEnter}
          />
        </label>
        <label>
          Токен підтвердження
          <input
            type="password"
            autoComplete="off"
            value={token}
            onChange={(event) => setToken(event.target.value)}
            onKeyDown={onEnter}
          />
        </label>
        <p className="muted">Токен підтвердження лишається лише в цьому вікні і після команди стирається.</p>
        <div className="row-controls">
          <button type="button" onClick={onClose} disabled={busy}>
            Скасувати
          </button>
          <button type="button" disabled={!ready} onClick={submit}>
            Підтвердити
          </button>
        </div>
      </div>
    </div>
  );
}

function normalizePhrase(value: string): string {
  return value.trim().split(/\s+/u).filter((part) => part !== "").join(" ");
}
