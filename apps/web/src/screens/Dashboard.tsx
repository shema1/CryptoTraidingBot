import { useEffect, useId, useRef, useState } from "react";

import { ApiCallError, apiGet, apiList, apiSend, confirmationDemand, type Schemas, type Session } from "../api/client";
import { openUiSocket } from "../api/socket";
import { asError, type UiError } from "../errors";
import { formatDelay, formatText } from "../format";
import { FieldHelp } from "../help/FieldHelp";
import { resolveFieldHelp } from "../help/resolve";
import { botStatusHelp, pauseHelp, riskStatusHelp } from "../labels";
import { useShell } from "../shell/context";
import { ErrorBanner } from "../ui/ErrorBanner";
import { ModeChip } from "../ui/ModeChip";
import { Truncated } from "../ui/States";
import { Time } from "../ui/Time";

// Reasons the DELETE endpoint accepts. MANUAL is a different command; the rest exit on their own.
const RELEASABLE_PAUSE_REASONS = new Set(["DRIFT", "MODEL_UNDERPERFORMS", "UNKNOWN_POSITION", "FOREIGN_HOST_ORDERS"]);

type Bot = Schemas["BotOut"];
type Risk = Schemas["RiskStatusOut"];
type Heartbeat = Schemas["HeartbeatResponse"];
type Delay = Schemas["DataDelayResponse"];

type ReleasePrompt = {
  title: string;
  phrase: string;
  run: (headers: Record<string, string>) => Promise<void>;
};

type Props = {
  session: Session;
  onUnauthorized: () => void;
};

export function Dashboard({ session, onUnauthorized }: Props) {
  const [bots, setBots] = useState<Bot[]>([]);
  const [risks, setRisks] = useState<Risk[]>([]);
  const [heartbeat, setHeartbeat] = useState<Heartbeat | null>(null);
  const [delay, setDelay] = useState<Delay | null>(null);
  const [error, setError] = useState<UiError | null>(null);
  const [botsPartial, setBotsPartial] = useState(false);
  const [notice, setNotice] = useState<string | null>(null);
  const [release, setRelease] = useState<ReleasePrompt | null>(null);
  const [busy, setBusy] = useState(false);
  const inflight = useRef(false);
  const shell = useShell();
  const releaseAllowed = shell.allowed("release_pause");

  useEffect(() => {
    let stop = false;
    const fail = (caught: unknown) => {
      if (stop) return;
      if (caught instanceof ApiCallError && caught.status === 401) {
        onUnauthorized();
        return;
      }
      setError(asError(caught, "Не вдалося оновити дашборд"));
    };
    const load = () => {
      void apiList<Bot>(session, "/bots")
        .then((listing) => {
          if (stop) return;
          setBots(listing.items);
          setBotsPartial(listing.truncated);
        })
        .catch(fail);
      void apiGet<Schemas["RiskStatusList"]>(session, "/risk/status")
        .then((body) => {
          if (!stop) setRisks(body.accounts);
        })
        .catch(fail);
      void apiGet<Heartbeat>(session, "/system/heartbeat")
        .then((body) => {
          if (!stop) setHeartbeat(body);
        })
        .catch(fail);
      void apiGet<Delay>(session, "/system/data-delay")
        .then((body) => {
          if (!stop) {
            setDelay(body);
            setError(null);
          }
        })
        .catch(fail);
    };
    load();
    const timer = window.setInterval(load, 5000);
    const close = openUiSocket(
      session,
      ["bots"],
      (channel, data) => {
        if (channel !== "bots" || !isBot(data)) return;
        setBots((rows) => merge(rows, data));
      },
      () => {
        if (!stop) onUnauthorized();
      },
    );
    return () => {
      stop = true;
      window.clearInterval(timer);
      close();
    };
  }, [session, onUnauthorized]);

  function applyBot(next: Bot, text: string) {
    setBots((rows) => merge(rows, next));
    setNotice(text);
    setError(null);
  }

  function releaseReason(bot: Bot, reason: string) {
    if (inflight.current || release !== null) return;
    inflight.current = true;
    setBusy(true);
    const path = `/bots/${encodeURIComponent(bot.id)}/pause-reasons/${encodeURIComponent(reason)}`;
    // The first request never carries confirm headers. Demo and Testnet finish here.
    // Live answers CONFIRMATION_REQUIRED; headers go out only from the dialog.
    void apiSend<Bot>(session, "DELETE", path)
      .then((next) => {
        applyBot(next, `${bot.symbol}: причину ${reason} знято`);
      })
      .catch((caught: unknown) => {
        if (caught instanceof ApiCallError && caught.status === 401) {
          onUnauthorized();
          return;
        }
        const demand = caught instanceof ApiCallError ? confirmationDemand(caught) : null;
        if (bot.mode === "live" && demand !== null) {
          if (shell.stopIsOpen()) {
            setError("Потрібне підтвердження. Закрийте вікно Emergency Stop і повторіть дію.");
            return;
          }
          setRelease({
            title: `Зняти ${reason}: ${bot.symbol}`,
            phrase: demand.phrase,
            run: async (headers) => {
              const next = await apiSend<Bot>(session, "DELETE", path, undefined, headers);
              applyBot(next, `${bot.symbol}: причину ${reason} знято`);
            },
          });
          return;
        }
        setNotice(null);
        setError(asError(caught, "Запит не виконано"));
      })
      .finally(() => {
        inflight.current = false;
        setBusy(false);
      });
  }

  const locked = busy || release !== null || !releaseAllowed;

  return (
    <div className="stack">
      <ErrorBanner error={error} />
      {notice !== null ? (
        <p className="banner banner--ok" role="status">
          {notice}
        </p>
      ) : null}
      <section className="cards">
        <HeartbeatCard heartbeat={heartbeat} />
        <DelayCard delay={delay} />
      </section>
      <section>
        <h2>Risk Engine</h2>
        {risks.length === 0 ? <p className="muted">Акаунтів немає.</p> : null}
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Акаунт</th>
                <th>
                  Статус <FieldHelp id="column.risk.status" />
                </th>
                <th>
                  Капітал <FieldHelp id="metric.equity" />
                </th>
                <th>
                  Баланс <FieldHelp id="metric.wallet_balance" />
                </th>
                <th>
                  Нереалізований PnL <FieldHelp id="metric.unrealized_pnl" />
                </th>
                <th>
                  Просадка <FieldHelp id="metric.drawdown" />
                </th>
                <th>
                  Звірка <FieldHelp id="column.risk.reconcile" />
                </th>
              </tr>
            </thead>
            <tbody>
              {risks.map((row) => (
                <tr key={row.account_id}>
                  <td>
                    {row.account_name} <ModeChip mode={row.mode} />
                  </td>
                  <td>
                    {row.risk_status} <StatusHelp id={riskStatusHelp(row.risk_status)} />
                  </td>
                  <td>{formatText(row.equity?.equity ?? null)}</td>
                  <td>{formatText(row.equity?.wallet_balance ?? null)}</td>
                  <td>{formatText(row.equity?.unrealized_pnl ?? null)}</td>
                  <td>{formatText(row.equity?.drawdown_pct ?? null)}</td>
                  <td><Time ms={row.last_reconcile_at_ms} /></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
      <section>
        <h2>Боти</h2>
        {botsPartial ? <Truncated what="ботів" /> : null}
        {bots.length === 0 ? <p className="muted">Ботів немає.</p> : null}
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>
                  Символ <FieldHelp id="bot.symbol" />
                </th>
                <th>
                  ТФ <FieldHelp id="bot.timeframe" />
                </th>
                <th>
                  Режим <FieldHelp id="bot.mode" />
                </th>
                <th>
                  Статус <FieldHelp id="column.bot.status" />
                </th>
                <th>
                  Пауза <FieldHelp id="column.bot.pause_reasons" />
                </th>
                <th>
                  Модель <FieldHelp id="bot.model" />
                </th>
                <th>
                  Оновлено <FieldHelp id="column.bot.updated" />
                </th>
              </tr>
            </thead>
            <tbody>
              {bots.map((bot) => (
                <tr key={bot.id}>
                  <td>{bot.symbol}</td>
                  <td>{bot.timeframe}</td>
                  <td>
                    <ModeChip mode={bot.mode} />
                  </td>
                  <td>
                    {bot.status} <StatusHelp id={botStatusHelp(bot.status)} />
                  </td>
                  <td>
                    {bot.pause_reasons.length === 0
                      ? "—"
                      : bot.pause_reasons.map((reason) => (
                          <span key={reason} className="pause-reason">
                            <span className="chip">
                              {reason} <StatusHelp id={pauseHelp(reason)} />
                            </span>
                            {RELEASABLE_PAUSE_REASONS.has(reason) ? (
                              <>
                                <button
                                  type="button"
                                  className="release"
                                  disabled={locked}
                                  aria-label={`Зняти ${reason} для ${bot.symbol}`}
                                  onClick={() => releaseReason(bot, reason)}
                                >
                                  Зняти
                                </button>
                                <FieldHelp id="action.release_pause" />
                              </>
                            ) : null}
                          </span>
                        ))}
                  </td>
                  <td>{formatText(bot.model_version)}</td>
                  <td><Time ms={bot.updated_at_ms} /></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
      {release !== null ? (
        <ReleaseDialog
          prompt={release}
          onClose={() => setRelease(null)}
          onUnauthorized={onUnauthorized}
        />
      ) : null}
    </div>
  );
}

function ReleaseDialog({
  prompt,
  onClose,
  onUnauthorized,
}: {
  prompt: ReleasePrompt;
  onClose: () => void;
  onUnauthorized: () => void;
}) {
  const titleId = useId();
  const help = resolveFieldHelp("action.release_pause");
  const phraseRef = useRef<HTMLInputElement>(null);
  const [typed, setTyped] = useState("");
  const [token, setToken] = useState("");
  const [localError, setLocalError] = useState<UiError | null>(null);
  const [pending, setPending] = useState(false);
  const sent = useRef(false);
  const phraseReady = normalizePhrase(typed) === normalizePhrase(prompt.phrase);
  const allowed = useShell().allowed("release_pause");
  const ready = phraseReady && token.trim() !== "" && !pending && allowed;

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
    if (!ready || sent.current) return;
    sent.current = true;
    setPending(true);
    setLocalError(null);
    void prompt
      .run({
        "X-Confirm-Token": token.trim(),
        "X-Confirm-Phrase": encodeURIComponent(normalizePhrase(typed)),
      })
      .then(() => onClose())
      .catch((caught: unknown) => {
        sent.current = false;
        if (caught instanceof ApiCallError && caught.status === 401) {
          onUnauthorized();
          return;
        }
        setLocalError(asError(caught, "Запит не виконано"));
        setToken("");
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
          {prompt.title} <FieldHelp id="action.release_pause" />
        </h2>
        {help?.long !== undefined ? <p>{help.long}</p> : null}
        {help?.warning !== undefined ? <p className="banner banner--warn">{help.warning}</p> : null}
        <ErrorBanner error={localError} />
        {allowed ? null : (
          <p className="banner banner--warn">Зв'язок із бекендом неповний: підтвердити цю дію зараз не можна.</p>
        )}
        <p>
          Введіть фразу точно: <strong>{prompt.phrase}</strong>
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
        <p className="muted">Токен лишається лише в цьому вікні і після команди стирається. Поле фрази порожнє, доки ви її не введете.</p>
        <div className="row-controls">
          <button type="button" onClick={onClose} disabled={pending}>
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

function HeartbeatCard({ heartbeat }: { heartbeat: Heartbeat | null }) {
  const liveness = livenessState(heartbeat?.problems ?? null);
  return (
    <article className="card">
      <h2>
        Heartbeat <FieldHelp id="metric.heartbeat" />
      </h2>
      {heartbeat === null ? <p className="muted">Ще немає відповіді.</p> : null}
      {heartbeat !== null ? (
        <>
          <p>
            {heartbeat.enabled ? "Ping увімкнено" : "Ping вимкнено"}{" "}
            {heartbeat.enabled ? null : <FieldHelp id="status.heartbeat.disabled" />}
          </p>
          <p>Останній доставлений ping: <Time ms={heartbeat.last_delivered_at_ms} /></p>
          <p>
            {liveness.label} <FieldHelp id={liveness.help} />
          </p>
          {heartbeat.problems !== null && heartbeat.problems.length > 0 ? (
            <ul>
              {heartbeat.problems.map((problem) => (
                <li key={problem}>{problem}</li>
              ))}
            </ul>
          ) : null}
        </>
      ) : null}
    </article>
  );
}

function livenessState(problems: string[] | null): { label: string; help: string } {
  if (problems === null) return { label: "Живість невідома", help: "status.heartbeat.unknown" };
  if (problems.length === 0) return { label: "Цикл живий", help: "status.heartbeat.alive" };
  return { label: "Цикл не живий", help: "metric.heartbeat" };
}

function DelayCard({ delay }: { delay: Delay | null }) {
  return (
    <article className="card">
      <h2>
        Затримка даних <FieldHelp id="metric.data_delay" />
      </h2>
      {delay === null ? <p className="muted">Ще немає відповіді.</p> : null}
      {delay !== null ? (
        <>
          <p className="muted">На <Time ms={delay.as_of_ms} /></p>
          <ul>
            {delay.items.map((item) => (
              <li key={`${item.symbol}:${item.timeframe}`}>
                {item.symbol} {item.timeframe}: {formatDelay(item.delay_ms)}
              </li>
            ))}
          </ul>
        </>
      ) : null}
    </article>
  );
}

function StatusHelp({ id }: { id: string | undefined }) {
  if (id === undefined) return null;
  return <FieldHelp id={id} />;
}

function isBot(data: unknown): data is Bot {
  return isRecord(data) && typeof data.id === "string" && typeof data.status === "string" && typeof data.symbol === "string";
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function normalizePhrase(value: string): string {
  return value.trim().split(/\s+/u).filter((part) => part !== "").join(" ");
}

function merge(rows: Bot[], incoming: Bot): Bot[] {
  const index = rows.findIndex((row) => row.id === incoming.id);
  if (index < 0) return [incoming, ...rows];
  const next = rows.slice();
  next[index] = incoming;
  return next;
}
