import { useState, type FormEvent } from "react";

import { apiGet, type Schemas, type Session } from "../api/client";
import { asError, type UiError } from "../errors";
import { FieldHelp } from "../help/FieldHelp";
import { ErrorBanner } from "../ui/ErrorBanner";

const DEFAULT_PORT = 8000;

type Props = {
  onEnter: (session: Session) => void;
};

export function Gate({ onEnter }: Props) {
  const [port, setPort] = useState(String(DEFAULT_PORT));
  const [token, setToken] = useState("");
  const [error, setError] = useState<UiError | null>(null);
  const [pending, setPending] = useState(false);

  async function submit(event: FormEvent) {
    event.preventDefault();
    const parsed = Number(port);
    if (!Number.isInteger(parsed) || parsed < 1 || parsed > 65535) {
      setError("Порт має бути цілим числом від 1 до 65535");
      return;
    }
    if (token.trim() === "") {
      setError("Введіть токен API");
      return;
    }
    const session = { token, port: parsed };
    setPending(true);
    setError(null);
    try {
      await apiGet<Schemas["HeartbeatResponse"]>(session, "/system/heartbeat");
      onEnter(session);
    } catch (caught) {
      setError(asError(caught, "Не вдалося звернутися до API"));
    } finally {
      setPending(false);
    }
  }

  return (
    <form className="gate" onSubmit={(event) => void submit(event)}>
      <h1>Crypto Trading Bot</h1>
      <p>Локальний дашборд. Токен не потрапляє в адресу сторінки і не зберігається в браузері.</p>
      <p className="muted">
        Токен — значення <code>API_TOKEN</code> з налаштувань бекенду, порт — <code>API_PORT</code>. Процес бота має
        бути запущений.
      </p>
      <label>
        <span>
          Порт API <FieldHelp id="session.api_port" />
        </span>
        <input
          inputMode="numeric"
          autoComplete="off"
          value={port}
          onChange={(event) => setPort(event.target.value)}
        />
      </label>
      <label>
        <span>
          Токен API <FieldHelp id="session.api_token" />
        </span>
        <input
          type="password"
          autoComplete="off"
          spellCheck={false}
          value={token}
          onChange={(event) => setToken(event.target.value)}
        />
      </label>
      <ErrorBanner error={error} />
      <button type="submit" disabled={pending}>
        {pending ? "Перевірка…" : "Увійти"}
      </button>
    </form>
  );
}
