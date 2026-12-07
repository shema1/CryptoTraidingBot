import { useEffect, useState } from "react";

import { ApiCallError, apiGet, apiList, type Schemas, type Session } from "../api/client";
import { openUiSocket } from "../api/socket";
import { formatDelay, formatText, formatUtc } from "../format";
import { FieldHelp } from "../help/FieldHelp";
import { botStatusHelp, pauseHelp, riskStatusHelp } from "../labels";

type Bot = Schemas["BotOut"];
type Risk = Schemas["RiskStatusOut"];
type Heartbeat = Schemas["HeartbeatResponse"];
type Delay = Schemas["DataDelayResponse"];

type Props = {
  session: Session;
  onUnauthorized: () => void;
};

export function Dashboard({ session, onUnauthorized }: Props) {
  const [bots, setBots] = useState<Bot[]>([]);
  const [risks, setRisks] = useState<Risk[]>([]);
  const [heartbeat, setHeartbeat] = useState<Heartbeat | null>(null);
  const [delay, setDelay] = useState<Delay | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let stop = false;
    const fail = (caught: unknown) => {
      if (stop) return;
      if (caught instanceof ApiCallError && caught.status === 401) {
        onUnauthorized();
        return;
      }
      setError(caught instanceof ApiCallError ? caught.message : "Не вдалося оновити дашборд");
    };
    const load = () => {
      void apiList<Bot>(session, "/bots")
        .then((rows) => {
          if (!stop) setBots(rows);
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

  return (
    <div className="stack">
      {error !== null ? <p className="banner banner--error">{error}</p> : null}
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
                    {row.account_name} <span className="muted">{row.mode}</span>
                  </td>
                  <td>
                    {row.risk_status} <StatusHelp id={riskStatusHelp(row.risk_status)} />
                  </td>
                  <td>{formatText(row.equity?.equity ?? null)}</td>
                  <td>{formatText(row.equity?.wallet_balance ?? null)}</td>
                  <td>{formatText(row.equity?.unrealized_pnl ?? null)}</td>
                  <td>{formatText(row.equity?.drawdown_pct ?? null)}</td>
                  <td>{formatUtc(row.last_reconcile_at_ms)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
      <section>
        <h2>Боти</h2>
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
                  <td>{bot.mode}</td>
                  <td>
                    {bot.status} <StatusHelp id={botStatusHelp(bot.status)} />
                  </td>
                  <td>
                    {bot.pause_reasons.length === 0
                      ? "—"
                      : bot.pause_reasons.map((reason) => (
                          <span key={reason} className="chip">
                            {reason} <StatusHelp id={pauseHelp(reason)} />
                          </span>
                        ))}
                  </td>
                  <td>{formatText(bot.model_version)}</td>
                  <td>{formatUtc(bot.updated_at_ms)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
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
          <p>Останній доставлений ping: {formatUtc(heartbeat.last_delivered_at_ms)}</p>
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
          <p className="muted">На {formatUtc(delay.as_of_ms)}</p>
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

function merge(rows: Bot[], incoming: Bot): Bot[] {
  const index = rows.findIndex((row) => row.id === incoming.id);
  if (index < 0) return [incoming, ...rows];
  const next = rows.slice();
  next[index] = incoming;
  return next;
}
