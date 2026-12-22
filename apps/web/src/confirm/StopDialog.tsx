// The one Emergency Stop dialog: the header button and the Risk screen open it (T6.10, b3-ui.md section 4).
// Protocol unchanged: the scope is chosen here, the request goes after the button and carries no token, because a
// stop only lowers risk. It is never disabled by the state of the link (M6).
import { useEffect, useId, useRef, useState } from "react";

import { ApiCallError, apiSend, type Schemas, type Session } from "../api/client";
import { asError, type UiError } from "../errors";
import { FieldHelp } from "../help/FieldHelp";
import { HelpExample } from "../help/HelpExample";
import { resolveFieldHelp } from "../help/resolve";
import type { Account } from "../shell/useShellData";
import { ErrorBanner } from "../ui/ErrorBanner";

type Props = {
  session: Session;
  // The last known accounts; the list may be empty when it could not be loaded — "all" still works.
  accounts: readonly Account[];
  initialScope: string;
  onClose: () => void;
  onDone: (text: string) => void;
  onUnauthorized: () => void;
};

export function StopDialog({ session, accounts, initialScope, onClose, onDone, onUnauthorized }: Props) {
  const titleId = useId();
  const [scope, setScope] = useState(initialScope);
  const [error, setError] = useState<UiError | null>(null);
  const [pending, setPending] = useState(false);
  const sent = useRef(false);
  const cancelRef = useRef<HTMLButtonElement>(null);
  const helpId = scope === "all" ? "action.stop_all" : "action.emergency_stop";
  const help = resolveFieldHelp(helpId);
  const chosen = accounts.find((row) => row.account_id === scope) ?? null;

  useEffect(() => {
    cancelRef.current?.focus();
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

  async function send(): Promise<string> {
    if (scope === "all") {
      const body = await apiSend<Schemas["EmergencyStopAllResult"]>(session, "POST", "/system/emergency-stop");
      return allStoppedText(body);
    }
    const body = await apiSend<Schemas["EmergencyStopStarted"]>(
      session,
      "POST",
      `/system/accounts/${encodeURIComponent(scope)}/emergency-stop`,
    );
    return startedText(body, chosen?.account_name ?? scope);
  }

  function submit() {
    if (sent.current) return;
    sent.current = true;
    setPending(true);
    setError(null);
    void send()
      .then((text) => {
        onDone(text);
        onClose();
      })
      .catch((caught: unknown) => {
        sent.current = false;
        if (caught instanceof ApiCallError && caught.status === 401) {
          onUnauthorized();
          return;
        }
        setError(asError(caught, "Запит не виконано"));
      })
      .finally(() => setPending(false));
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
          Emergency Stop <FieldHelp id={helpId} />
        </h2>
        <label>
          Що зупинити
          <select value={scope} disabled={pending} onChange={(event) => setScope(event.target.value)}>
            <option value="all">Усі акаунти цього комп'ютера</option>
            {accounts.map((row) => (
              <option key={row.account_id} value={row.account_id}>
                {row.account_name} · {row.mode.toUpperCase()}
              </option>
            ))}
            {scope !== "all" && chosen === null ? <option value={scope}>Вибраний акаунт</option> : null}
          </select>
        </label>
        {help?.long !== undefined ? <p>{help.long}</p> : null}
        {help?.example !== undefined ? <HelpExample example={help.example} /> : null}
        {help?.warning !== undefined ? <p className="banner banner--warn">{help.warning}</p> : null}
        <ErrorBanner error={error} />
        <div className="row-controls">
          <button ref={cancelRef} type="button" onClick={onClose} disabled={pending}>
            Скасувати
          </button>
          <button type="button" className="button-danger" disabled={pending} onClick={submit}>
            {pending ? "Зупиняю…" : scope === "all" ? "Зупинити все" : "Зупинити акаунт"}
          </button>
        </div>
      </div>
    </div>
  );
}

function startedText(body: Schemas["EmergencyStopStarted"], name: string): string {
  const tail = body.unattended
    ? " Процес цей акаунт не веде: позиції закрийте на біржі."
    : " Протокол продовжить сам.";
  return `Emergency Stop для ${name} записано.${tail}`;
}

function allStoppedText(body: Schemas["EmergencyStopAllResult"]): string {
  const failed = body.failed.length === 0 ? "" : ` Не записано: ${body.failed.length}.`;
  const alone =
    body.unattended.length === 0 ? "" : ` Без задачі протоколу: ${body.unattended.length} — закрийте позиції на біржі.`;
  return `Зупинку записано для ${body.started.length} акаунтів.${failed}${alone}`;
}
