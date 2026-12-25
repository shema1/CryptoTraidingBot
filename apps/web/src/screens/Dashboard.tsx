import { useCallback, useEffect, useState } from "react";

import { apiGet, apiList, type Schemas, type Session } from "../api/client";
import { openUiSocket } from "../api/socket";
import { usePolled, type Polled } from "../api/usePolled";
import { ConfirmDialog } from "../confirm/ConfirmDialog";
import { useConfirmedCommands } from "../confirm/command";
import type { UiError } from "../errors";
import { formatDelay, formatPercent, formatText, formatUsdt } from "../format";
import { FieldHelp } from "../help/FieldHelp";
import { botStatusHelp, pauseHelp, riskStatusHelp } from "../labels";
import { useShell } from "../shell/context";
import { ErrorBanner } from "../ui/ErrorBanner";
import { MechanicalChip } from "../ui/MechanicalChip";
import { ModeChip } from "../ui/ModeChip";
import { Empty, Running, SourceState, Truncated } from "../ui/States";
import { Time } from "../ui/Time";
import { Word, wordFor } from "../ui/Word";
import { AttentionBlock } from "./AttentionBlock";
import { heartbeatState } from "./heartbeat";

// Reasons the DELETE endpoint accepts. MANUAL is a different command; the rest exit on their own.
const RELEASABLE_PAUSE_REASONS = new Set(["DRIFT", "MODEL_UNDERPERFORMS", "UNKNOWN_POSITION", "FOREIGN_HOST_ORDERS"]);

type Bot = Schemas["BotOut"];
type Heartbeat = Schemas["HeartbeatResponse"];
type Delay = Schemas["DataDelayResponse"];

type Props = {
  session: Session;
  onUnauthorized: () => void;
};

export function Dashboard({ session, onUnauthorized }: Props) {
  const bots = usePolled(
    useCallback(() => apiList<Bot>(session, "/bots"), [session]),
    onUnauthorized,
    "Не вдалося прочитати ботів",
  );
  const risks = usePolled(
    useCallback(() => apiGet<Schemas["RiskStatusList"]>(session, "/risk/status"), [session]),
    onUnauthorized,
    "Не вдалося прочитати стан ризику",
  );
  const heartbeat = usePolled(
    useCallback(() => apiGet<Heartbeat>(session, "/system/heartbeat"), [session]),
    onUnauthorized,
    "Не вдалося прочитати heartbeat",
  );
  const delay = usePolled(
    useCallback(() => apiGet<Delay>(session, "/system/data-delay"), [session]),
    onUnauthorized,
    "Не вдалося прочитати затримку даних",
  );
  const [commandError, setCommandError] = useState<UiError | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [attentionTick, setAttentionTick] = useState(0);
  const releaseAllowed = useShell().allowed("release_pause");
  const commands = useConfirmedCommands(session, onUnauthorized, (error) => {
    setNotice(null);
    setCommandError(error);
  });
  const updateBots = bots.update;

  useEffect(() => {
    let stop = false;
    const close = openUiSocket(
      session,
      ["bots"],
      (channel, data) => {
        if (channel !== "bots" || !isBot(data)) return;
        updateBots((listing) => ({ ...listing, items: merge(listing.items, data) }));
      },
      () => {
        if (!stop) onUnauthorized();
      },
    );
    return () => {
      stop = true;
      close();
    };
  }, [session, onUnauthorized, updateBots]);

  // The first request never carries confirm headers. Demo and Testnet finish here; when the backend asks for a
  // confirmation (Live), the shared dialog sends the phrase and token in a new request.
  function releaseReason(bot: Pick<Bot, "id" | "symbol" | "mode">, reason: string) {
    const word = wordFor(pauseHelp(reason), reason);
    commands.send<Bot>({
      command: "release_pause",
      method: "DELETE",
      path: `/bots/${encodeURIComponent(bot.id)}/pause-reasons/${encodeURIComponent(reason)}`,
      title: `Зняти «${word}»: ${bot.symbol}`,
      helpId: "action.release_pause",
      facts: [`Бот: ${bot.symbol} (${bot.mode})`, `Причина паузи: ${word} (${reason})`],
      done: (next) => {
        updateBots((listing) => ({ ...listing, items: merge(listing.items, next) }));
        finished(`${bot.symbol}: причину «${word}» знято`);
      },
    });
  }

  function finished(text: string) {
    setNotice(text);
    setCommandError(null);
    setAttentionTick((value) => value + 1);
  }

  const locked = commands.locked || !releaseAllowed;

  return (
    <div className="stack">
      <ErrorBanner error={commandError} onDismiss={() => setCommandError(null)} />
      {notice !== null ? (
        <p className="banner banner--ok" role="status">
          {notice}
        </p>
      ) : null}
      <Running title={commands.running} />
      <AttentionBlock
        session={session}
        onUnauthorized={onUnauthorized}
        commands={commands}
        onRelease={releaseReason}
        onDone={finished}
        tick={attentionTick}
      />
      <section className="cards">
        <HeartbeatCard source={heartbeat} />
        <DelayCard source={delay} />
      </section>
      <section>
        <h2>Ризик по акаунтах</h2>
        <SourceState data={risks.data} error={risks.error} />
        {risks.data !== null && risks.data.accounts.length === 0 ? (
          <Empty title="Акаунтів ще немає">
            Акаунт біржі поки створюється лише запитом до API: кроки — docs/runbooks/getting-started.md, розділ 2.
          </Empty>
        ) : null}
        {risks.data !== null && risks.data.accounts.length > 0 ? (
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Акаунт</th>
                  <th>
                    Стан <FieldHelp id="column.risk.status" />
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
                {risks.data.accounts.map((row) => (
                  <tr key={row.account_id}>
                    <td>
                      {row.account_name} <ModeChip mode={row.mode} />
                    </td>
                    <td>
                      <Word id={riskStatusHelp(row.risk_status)} code={row.risk_status} />
                    </td>
                    <td>{formatUsdt(row.equity?.equity)}</td>
                    <td>{formatUsdt(row.equity?.wallet_balance)}</td>
                    <td>{formatUsdt(row.equity?.unrealized_pnl)}</td>
                    <td>{formatPercent(row.equity?.drawdown_pct)}</td>
                    <td>
                      <Time ms={row.last_reconcile_at_ms} />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : null}
      </section>
      <section>
        <h2>Боти</h2>
        <SourceState data={bots.data} error={bots.error} />
        {bots.data?.truncated === true ? <Truncated what="ботів" /> : null}
        {bots.data !== null && bots.data.items.length === 0 ? (
          <Empty title="Ботів ще немає">
            Створіть бота в розділі «Боти» → «Новий бот»: потрібні акаунт біржі й модель зі статусом «Кандидат» або
            «Затверджена».
          </Empty>
        ) : null}
        {bots.data !== null && bots.data.items.length > 0 ? (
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
                    Стан <FieldHelp id="column.bot.status" />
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
                {bots.data.items.map((bot) => (
                  <tr key={bot.id}>
                    <td>{bot.symbol}</td>
                    <td>{bot.timeframe}</td>
                    <td>
                      <ModeChip mode={bot.mode} />
                    </td>
                    <td>
                      <Word id={botStatusHelp(bot.status)} code={bot.status} />
                    </td>
                    <td>
                      {bot.pause_reasons.length === 0
                        ? "—"
                        : bot.pause_reasons.map((reason) => (
                            <span key={reason} className="pause-reason">
                              <span className="chip">
                                <Word id={pauseHelp(reason)} code={reason} />
                              </span>
                              {RELEASABLE_PAUSE_REASONS.has(reason) ? (
                                <>
                                  <button
                                    type="button"
                                    className="release"
                                    disabled={locked}
                                    aria-label={`Зняти «${wordFor(pauseHelp(reason), reason)}» для ${bot.symbol}`}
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
                    <td>
                      {formatText(bot.model_version)} <MechanicalChip show={bot.mechanical} />
                    </td>
                    <td>
                      <Time ms={bot.updated_at_ms} />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : null}
      </section>
      {commands.prompt !== null ? (
        <ConfirmDialog prompt={commands.prompt} onClose={commands.close} onUnauthorized={onUnauthorized} />
      ) : null}
    </div>
  );
}

// An old "the loop is alive" must not stay on screen once it can no longer be checked.
function HeartbeatCard({ source }: { source: Polled<Heartbeat> }) {
  const unreachable = useShell().link.health === "unreachable";
  const heartbeat = source.data;
  const liveness = heartbeatState(heartbeat?.problems ?? null, { failed: source.error !== null, unreachable });
  const stale = liveness.stale;
  return (
    <article className="card">
      <h2>
        Heartbeat <FieldHelp id="metric.heartbeat" />
      </h2>
      <SourceState data={heartbeat} error={source.error} />
      {heartbeat !== null || stale ? (
        <p>
          <strong>{liveness.label}</strong> <FieldHelp id={liveness.help} />
        </p>
      ) : null}
      {heartbeat !== null ? (
        <>
          <p>
            {heartbeat.enabled ? "Ping увімкнено" : "Ping вимкнено"}{" "}
            {heartbeat.enabled ? null : <FieldHelp id="status.heartbeat.disabled" />}
          </p>
          <p>
            Останній доставлений ping: <Time ms={heartbeat.last_delivered_at_ms} />
          </p>
          {!stale && heartbeat.problems !== null && heartbeat.problems.length > 0 ? (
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

function DelayCard({ source }: { source: Polled<Delay> }) {
  const delay = source.data;
  return (
    <article className="card">
      <h2>
        Затримка даних <FieldHelp id="metric.data_delay" />
      </h2>
      <SourceState data={delay} error={source.error} />
      {delay !== null ? (
        <>
          <p className="muted">
            На <Time ms={delay.as_of_ms} />
          </p>
          {delay.items.length === 0 ? (
            <p className="muted">Рядів свічок ще немає: вони з'являться після докачування даних.</p>
          ) : null}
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

function isBot(data: unknown): data is Bot {
  return isRecord(data) && typeof data.id === "string" && typeof data.status === "string" && typeof data.symbol === "string";
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function merge(rows: Bot[], incoming: Bot): Bot[] {
  const index = rows.findIndex((row) => row.id === incoming.id);
  if (index < 0) return [incoming, ...rows];
  const next = rows.slice();
  next[index] = incoming;
  return next;
}
