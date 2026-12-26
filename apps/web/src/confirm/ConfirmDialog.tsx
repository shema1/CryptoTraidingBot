// The one confirmation dialog for commands the backend holds for a phrase and a token (T6.10–T6.12, T6.16):
// the phrase is shown, not filled in; the button stays disabled until the typed phrase matches and the token is
// not empty; the token lives only in this dialog and is wiped after a try.
import { useEffect, useId, useRef, useState } from "react";

import type { UiError } from "../errors";
import { FieldHelp } from "../help/FieldHelp";
import { HelpExample } from "../help/HelpExample";
import { helpEntries, resolveFieldHelp } from "../help/resolve";
import { useShell } from "../shell/context";
import { ErrorBanner } from "../ui/ErrorBanner";
import { confirmFailure, confirmHeaders, confirmReady, submitOnce, type ConfirmPrompt } from "./command";

type Props = {
  prompt: ConfirmPrompt;
  onClose: () => void;
  onUnauthorized: () => void;
};

export function ConfirmDialog({ prompt, onClose, onUnauthorized }: Props) {
  const titleId = useId();
  const help = resolveFieldHelp(prompt.helpId);
  const phraseRef = useRef<HTMLInputElement>(null);
  const [phrase, setPhrase] = useState(prompt.phrase);
  const [fields, setFields] = useState(prompt.fields);
  const [unreadable, setUnreadable] = useState(prompt.previousUnreadable);
  const facts = unreadable ? [...prompt.facts, ...prompt.unreadableFacts] : prompt.facts;
  const [typed, setTyped] = useState("");
  const [token, setToken] = useState("");
  const [localError, setLocalError] = useState<UiError | null>(null);
  const [pending, setPending] = useState(false);
  const sent = useRef(false);
  const allowed = useShell().allowed(prompt.command);
  const ready = confirmReady({ typed, phrase, token, pending, allowed });

  useEffect(() => {
    phraseRef.current?.focus();
  }, []);

  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.key !== "Escape" || pending) return;
      event.preventDefault();
      onClose();
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [onClose, pending]);

  function submit() {
    if (!ready) return;
    void submitOnce(sent, () => prompt.run(confirmHeaders(typed, token)), {
      start: () => {
        setPending(true);
        setLocalError(null);
      },
      done: () => onClose(),
      failed: (caught) => {
        setToken("");
        const failure = confirmFailure(caught, phrase, unreadable);
        if (failure.kind === "unauthorized") {
          onUnauthorized();
          return;
        }
        if (failure.kind === "new_phrase") {
          setPhrase(failure.phrase);
          setFields(failure.fields);
          setTyped("");
          setLocalError("Стан змінився, тож фраза тепер інша. Перевірте дані й введіть нову фразу.");
          phraseRef.current?.focus();
          return;
        }
        if (failure.kind === "unreadable") {
          setUnreadable(true);
          setFields(failure.fields);
          setTyped("");
          setLocalError("Збережені ліміти щойно стали нечитними. Прочитайте вікно ще раз і введіть фразу знову.");
          phraseRef.current?.focus();
          return;
        }
        setLocalError(failure.error);
      },
      settled: () => setPending(false),
    });
  }

  return (
    <div
      className="dialog-back"
      role="presentation"
      onClick={() => {
        if (!pending) onClose();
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
          {prompt.title} <FieldHelp id={prompt.helpId} />
        </h2>
        {help !== undefined ? <p>{help.short}</p> : null}
        {help?.long !== undefined ? <p>{help.long}</p> : null}
        {help?.example !== undefined ? <HelpExample example={help.example} /> : null}
        {help?.warning !== undefined ? <p className="banner banner--warn">{help.warning}</p> : null}
        {facts.length > 0 ? (
          <ul>
            {facts.map((line) => (
              <li key={line}>{line}</li>
            ))}
          </ul>
        ) : null}
        {fields.length > 0 ? (
          <p>
            {unreadable
              ? "Попередні ліміти не прочитати, порівняти немає з чим. Ви задаєте заново всі поля:"
              : "Поля, які стають ризиковішими:"}{" "}
            {fields.map((name) => (
              <span key={name} className="chip" title={name}>
                {helpEntries[`risk.${name}`]?.label ?? name} <FieldHelp id={`risk.${name}`} />
              </span>
            ))}
          </p>
        ) : null}
        <ErrorBanner error={localError} />
        {allowed ? null : (
          <p className="banner banner--warn">Зв'язок із бекендом неповний: підтвердити цю дію зараз не можна.</p>
        )}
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
            onKeyDown={(event) => {
              if (event.key === "Enter") {
                event.preventDefault();
                submit();
              }
            }}
          />
        </label>
        <label>
          Токен підтвердження
          <input
            type="password"
            autoComplete="off"
            value={token}
            onChange={(event) => setToken(event.target.value)}
            onKeyDown={(event) => {
              if (event.key === "Enter") {
                event.preventDefault();
                submit();
              }
            }}
          />
        </label>
        <p className="muted">
          Токен лишається лише в цьому вікні і після команди стирається. Поле фрази порожнє, доки ви її не введете.
        </p>
        <div className="row-controls">
          <button type="button" onClick={onClose} disabled={pending}>
            Скасувати
          </button>
          <button type="button" disabled={!ready} onClick={submit}>
            {pending ? "Підтверджую…" : "Підтвердити"}
          </button>
        </div>
      </div>
    </div>
  );
}
