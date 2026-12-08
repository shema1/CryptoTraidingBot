import { useEffect, useId, useRef, useState } from "react";

import {
  ApiCallError,
  apiGet,
  apiSend,
  confirmationDemand,
  type Schemas,
  type Session,
} from "../api/client";
import { openUiSocket } from "../api/socket";
import { formatText, formatUtc } from "../format";
import { FieldHelp } from "../help/FieldHelp";
import { formatLiveRisk, smallerDecimal, type LiveBasis } from "../help/live";
import { fieldConstraints, resolveFieldHelp } from "../help/resolve";
import { emergencyRunHelp, emergencyStepHelp, riskStatusHelp } from "../labels";

type Risk = Schemas["RiskStatusOut"];
type Limits = Schemas["RiskLimitsOut"];
type LimitKey = keyof Limits;
type Alert = Schemas["AlertItem"];
type Progress = Schemas["EmergencyStepsOut"];
type Equity = Schemas["EquityOut"];
type Kind = "decimal" | "int" | "optional";

type LimitField = {
  key: LimitKey;
  help: string;
  kind: Kind;
};

type PhraseAction = {
  mode: "phrase";
  title: string;
  helpId: string;
  phrase: string;
  fields: readonly string[];
  run: (headers: Record<string, string>) => Promise<void>;
};

type StopAction = {
  mode: "stop";
  title: string;
  helpId: string;
  confirmLabel: string;
  run: () => Promise<void>;
};

type Action = PhraseAction | StopAction;

type Props = {
  session: Session;
  onUnauthorized: () => void;
};

const LIMIT_FIELDS: readonly LimitField[] = [
  { key: "risk_per_trade_pct", help: "risk.risk_per_trade_pct", kind: "decimal" },
  { key: "max_leverage", help: "risk.max_leverage", kind: "decimal" },
  { key: "max_open_positions", help: "risk.max_open_positions", kind: "int" },
  { key: "max_total_exposure_pct", help: "risk.max_total_exposure_pct", kind: "decimal" },
  { key: "max_notional_per_symbol_usd", help: "risk.max_notional_per_symbol_usd", kind: "decimal" },
  { key: "daily_loss_limit_pct", help: "risk.daily_loss_limit_pct", kind: "decimal" },
  { key: "max_drawdown_pct", help: "risk.max_drawdown_pct", kind: "decimal" },
  { key: "max_consecutive_losses", help: "risk.max_consecutive_losses", kind: "int" },
  { key: "cooldown_bars", help: "risk.cooldown_bars", kind: "int" },
  { key: "max_trades_per_day", help: "risk.max_trades_per_day", kind: "int" },
  { key: "min_liq_distance_sl_multiple", help: "risk.min_liq_distance_sl_multiple", kind: "decimal" },
  { key: "max_slippage_bps", help: "risk.max_slippage_bps", kind: "decimal" },
  { key: "min_equity_usd", help: "risk.min_equity_usd", kind: "decimal" },
  { key: "max_funding_rate_abs", help: "risk.max_funding_rate_abs", kind: "optional" },
];

const STEP_TITLES = [
  "1. Запис зупинки, нові входи заблоковано",
  "2. Скасування вхідних ордерів",
  "3. Закриття позицій",
  "4. Перевірка, що позицій немає",
  "5. Скасування захисних ордерів",
  "6. Звіт і завершення",
] as const;

const DECIMAL = /^\d+(\.\d+)?$/u;
const INTEGER = /^[1-9]\d*$/u;

export function RiskScreen({ session, onUnauthorized }: Props) {
  const [risks, setRisks] = useState<Risk[]>([]);
  const [accountId, setAccountId] = useState<string | null>(null);
  const [draft, setDraft] = useState<Record<LimitKey, string>>(emptyDraft);
  const [missingConfig, setMissingConfig] = useState(false);
  const [configVersion, setConfigVersion] = useState<number | null>(null);
  const [loosening, setLoosening] = useState(false);
  const [progress, setProgress] = useState<Progress | null>(null);
  const [alerts, setAlerts] = useState<Alert[]>([]);
  const [alertsNote, setAlertsNote] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [action, setAction] = useState<Action | null>(null);
  const [tick, setTick] = useState(0);
  const [configTick, setConfigTick] = useState(0);
  const inflight = useRef(false);
  // The open dialog, read synchronously: a slow probe must not replace an Emergency Stop dialog opened meanwhile.
  const actionRef = useRef<Action | null>(null);

  function openAction(next: Action | null) {
    actionRef.current = next;
    setAction(next);
  }

  useEffect(() => {
    const first = risks[0];
    if (first === undefined) return;
    const fallback = first.account_id;
    setAccountId((current) =>
      current !== null && risks.some((row) => row.account_id === current) ? current : fallback,
    );
  }, [risks]);

  useEffect(() => {
    let stop = false;
    const fail = (caught: unknown) => {
      if (stop) return;
      if (caught instanceof ApiCallError && caught.status === 401) {
        onUnauthorized();
        return;
      }
      setError(caught instanceof ApiCallError ? caught.message : "Не вдалося оновити ризики");
    };
    const load = () => {
      void apiGet<Schemas["RiskStatusList"]>(session, "/risk/status")
        .then((body) => {
          if (!stop) setRisks(body.accounts);
        })
        .catch(fail);
    };
    load();
    const timer = window.setInterval(load, 5000);
    return () => {
      stop = true;
      window.clearInterval(timer);
    };
  }, [session, onUnauthorized, tick]);

  useEffect(() => {
    let stop = false;
    const load = () => {
      void apiGet<Schemas["AlertsResponse"]>(session, "/system/alerts")
        .then((body) => {
          if (stop) return;
          setAlerts(body.alerts);
          setAlertsNote(null);
        })
        .catch((caught: unknown) => {
          if (stop) return;
          if (caught instanceof ApiCallError && caught.status === 401) {
            onUnauthorized();
            return;
          }
          if (caught instanceof ApiCallError && caught.code === "ALERTS_UNAVAILABLE") {
            setAlerts([]);
            setAlertsNote(caught.message);
            return;
          }
          setError(caught instanceof ApiCallError ? caught.message : "Не вдалося прочитати сповіщення");
        });
    };
    load();
    const timer = window.setInterval(load, 5000);
    const close = openUiSocket(
      session,
      ["alerts"],
      (_channel, data) => {
        const rows = readAlerts(data);
        if (rows !== null) {
          setAlerts(rows);
          setAlertsNote(null);
        }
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
  }, [session, onUnauthorized, tick]);

  useEffect(() => {
    if (accountId === null) return;
    let stop = false;
    void apiGet<Schemas["RiskConfigOut"]>(session, `/risk/accounts/${accountId}/config`)
      .then((body) => {
        if (stop) return;
        setDraft(draftFrom(body.limits));
        setConfigVersion(body.version);
        setLoosening(body.loosening);
        setMissingConfig(false);
      })
      .catch((caught: unknown) => {
        if (stop) return;
        if (caught instanceof ApiCallError && caught.status === 401) {
          onUnauthorized();
          return;
        }
        if (caught instanceof ApiCallError && caught.code === "RISK_CONFIG_NOT_FOUND") {
          setDraft(emptyDraft());
          setConfigVersion(null);
          setLoosening(false);
          setMissingConfig(true);
          return;
        }
        setError(caught instanceof ApiCallError ? caught.message : "Не вдалося прочитати ліміти");
      });
    return () => {
      stop = true;
    };
  }, [session, accountId, configTick, onUnauthorized]);

  useEffect(() => {
    if (accountId === null) return;
    let stop = false;
    const load = () => {
      void apiGet<Progress>(session, `/system/accounts/${accountId}/emergency-stop/steps`)
        .then((body) => {
          if (!stop) setProgress(body);
        })
        .catch((caught: unknown) => {
          if (stop) return;
          if (caught instanceof ApiCallError && caught.status === 401) onUnauthorized();
        });
    };
    load();
    const timer = window.setInterval(load, 5000);
    return () => {
      stop = true;
      window.clearInterval(timer);
    };
  }, [session, accountId, tick, onUnauthorized]);

  const selected = risks.find((row) => row.account_id === accountId) ?? null;
  const basis = basisOf(selected?.equity ?? null);
  const activeStops = risks.filter((row) => row.emergency_stop !== null);
  const exitAllReady =
    activeStops.length > 0 && activeStops.every((row) => row.emergency_stop?.status === "COMPLETED");
  const stalled = selected !== null && snapshotsStalled(alerts, selected.account_id);

  function changed(text: string, reloadConfig: boolean) {
    setNotice(text);
    setError(null);
    setTick((value) => value + 1);
    if (reloadConfig) setConfigTick((value) => value + 1);
  }

  function failAction(caught: unknown) {
    if (caught instanceof ApiCallError && caught.status === 401) {
      onUnauthorized();
      return;
    }
    setError(messageOf(caught));
  }

  function probe<T>(
    method: "POST" | "PUT",
    path: string,
    body: unknown,
    title: string,
    helpId: string,
    done: (value: T) => void,
  ) {
    if (inflight.current) return;
    inflight.current = true;
    setBusy(true);
    void apiSend<T>(session, method, path, body)
      .then((value) => {
        done(value);
      })
      .catch((caught: unknown) => {
        if (caught instanceof ApiCallError && caught.status === 401) {
          onUnauthorized();
          return;
        }
        const demand = caught instanceof ApiCallError ? confirmationDemand(caught) : null;
        if (demand !== null && caught instanceof ApiCallError) {
          if (actionRef.current !== null) {
            setError(`${title}: потрібне підтвердження. Закрийте відкрите вікно і повторіть дію.`);
            return;
          }
          openAction({
            mode: "phrase",
            title,
            helpId,
            phrase: demand.phrase,
            fields: demand.fields,
            run: async (headers) => {
              const value = await apiSend<T>(session, method, path, body, headers);
              done(value);
            },
          });
          return;
        }
        failAction(caught);
      })
      .finally(() => {
        inflight.current = false;
        setBusy(false);
      });
  }

  function save() {
    if (selected === null) return;
    const body = limitBody(draft);
    if (typeof body === "string") {
      setError(body);
      return;
    }
    probe<Schemas["RiskConfigSaved"]>(
      "PUT",
      `/risk/accounts/${selected.account_id}/config`,
      body,
      "Послабити ліміти",
      "action.loosen_limits",
      (saved) => changed(`${selected.account_name}: ${savedText(saved)}`, true),
    );
  }

  const locked = busy || action !== null;
  // Emergency Stop waits only for an open dialog (it is modal anyway): not for another command in flight and not for
  // the risk list, which may fail to load while the stop itself would still work.
  const stopLocked = action !== null;

  return (
    <div className="stack">
      {error !== null ? <p className="banner banner--error">{error}</p> : null}
      {notice !== null ? (
        <p className="banner banner--ok" role="status">
          {notice}
        </p>
      ) : null}
      <section className="card">
        <h2>
          Emergency Stop <FieldHelp id="action.emergency_stop" />
        </h2>
        <div className="row-controls">
          <button
            type="button"
            className="button-danger"
            disabled={stopLocked}
            onClick={() =>
              openAction({
                mode: "stop",
                title: "Зупинити все",
                helpId: "action.stop_all",
                confirmLabel: "Зупинити все",
                run: async () => {
                  const body = await apiSend<Schemas["EmergencyStopAllResult"]>(session, "POST", "/system/emergency-stop");
                  changed(allStoppedText(body), false);
                },
              })
            }
          >
            Зупинити все
          </button>
          <FieldHelp id="action.stop_all" />
          <button
            type="button"
            disabled={locked || !exitAllReady}
            onClick={() => {
              probe<Schemas["EmergencyReleaseAllResult"]>(
                "POST",
                "/system/emergency-stop/release",
                undefined,
                "Вийти з Emergency Stop на цьому комп'ютері",
                "action.exit_emergency_stop",
                (body) => changed(releaseAllText(body), false),
              );
            }}
          >
            Вийти з усіх
          </button>
          <FieldHelp id="action.exit_emergency_stop" />
        </div>
        {activeStops.length === 0 ? <p className="muted">Активної аварійної зупинки немає.</p> : null}
        {activeStops.length > 0 && !exitAllReady ? (
          <p className="muted">
            Вихід усіх доступний, коли кожен активний запуск у статусі COMPLETED. Завершений акаунт можна відпустити
            окремо.
          </p>
        ) : null}
      </section>

      {risks.length === 0 ? <p className="muted">Акаунтів немає.</p> : null}
      {risks.length > 0 ? (
        <label>
          Акаунт
          <select
            value={accountId ?? ""}
            onChange={(event) => {
              setAccountId(event.target.value);
              setDraft(emptyDraft());
              setProgress(null);
              setConfigVersion(null);
              setMissingConfig(false);
              setNotice(null);
              setError(null);
            }}
          >
            {risks.map((row) => (
              <option key={row.account_id} value={row.account_id}>
                {row.account_name} ({row.mode})
              </option>
            ))}
          </select>
        </label>
      ) : null}

      {selected !== null ? (
        <>
          <AccountStatus
            row={selected}
            stalled={stalled}
            locked={locked}
            stopLocked={stopLocked}
            onStop={() =>
              openAction({
                mode: "stop",
                title: `Emergency Stop: ${selected.account_name}`,
                helpId: "action.emergency_stop",
                confirmLabel: "Зупинити акаунт",
                run: async () => {
                  const body = await apiSend<Schemas["EmergencyStopStarted"]>(
                    session,
                    "POST",
                    `/system/accounts/${selected.account_id}/emergency-stop`,
                  );
                  changed(startedText(body, selected.account_name), false);
                },
              })
            }
            onExit={() =>
              probe<Schemas["EmergencyReleased"]>(
                "POST",
                `/system/accounts/${selected.account_id}/emergency-stop/release`,
                undefined,
                `Вийти з Emergency Stop: ${selected.account_name}`,
                "action.exit_emergency_stop",
                (body) => changed(releasedText(body), false),
              )
            }
            onHalt={() =>
              probe<Schemas["RiskAnchorsOut"]>(
                "POST",
                `/risk/accounts/${selected.account_id}/halt/release`,
                undefined,
                `Вийти з HALTED: ${selected.account_name}`,
                "action.release_halt",
                (body) => changed(anchorsText(body), false),
              )
            }
            onReanchor={() =>
              probe<Schemas["RiskAnchorsOut"]>(
                "POST",
                `/risk/accounts/${selected.account_id}/anchors/reset`,
                undefined,
                `Перезакріпити якорі: ${selected.account_name}`,
                "action.reset_anchors",
                (body) => changed(anchorsText(body), false),
              )
            }
          />
          <ProgressView progress={progress} />
          <section>
            <h2>Ліміти</h2>
            {missingConfig ? (
              <p className="banner banner--warn">Лімітів ще немає: нових входів немає. Перше збереження створить версію.</p>
            ) : (
              <p className="muted">
                Версія {formatText(configVersion === null ? null : String(configVersion))}
                {loosening ? " · ця версія була послабленням" : ""} <FieldHelp id="column.risk.version" />
              </p>
            )}
            <p className="muted">Рядок «Зараз» — ілюстрація за капіталом зі знімка. Розмір ордера рахує Risk Engine.</p>
            <div className="limit-grid">
              {LIMIT_FIELDS.map((field) => {
                const value = draft[field.key];
                const live = formatLiveRisk(field.help, liveValue(field, value), basis);
                return (
                  <label key={field.key}>
                    <span className="label-line">
                      {field.key} <FieldHelp id={field.help} value={liveValue(field, value) ?? ""} basis={basis} />
                    </span>
                    <input
                      type="text"
                      inputMode={field.kind === "int" ? "numeric" : "decimal"}
                      autoComplete="off"
                      spellCheck={false}
                      value={value}
                      onChange={(event) =>
                        setDraft((current) => ({
                          ...current,
                          [field.key]: event.target.value,
                        }))
                      }
                    />
                    {live !== undefined ? <p className="live">{live}</p> : null}
                  </label>
                );
              })}
            </div>
            <div className="row-controls">
              <button type="button" disabled={locked} onClick={save}>
                Зберегти ліміти
              </button>
              <FieldHelp id="action.loosen_limits" />
            </div>
            <p className="muted">
              Посилення зберігається одразу. Послаблення цей крок не підтверджує: бекенд відхилить його, і тоді
              з'явиться діалог із фразою.
            </p>
          </section>
        </>
      ) : null}

      <Alerts alerts={alerts} note={alertsNote} locked={locked} session={session} onUnauthorized={onUnauthorized} onDone={() => setTick((value) => value + 1)} onError={setError} />

      {action !== null ? (
        <ActionDialog
          action={action}
          onClose={() => openAction(null)}
          onUnauthorized={onUnauthorized}
        />
      ) : null}
    </div>
  );
}

function AccountStatus({
  row,
  stalled,
  locked,
  stopLocked,
  onStop,
  onExit,
  onHalt,
  onReanchor,
}: {
  row: Risk;
  stalled: boolean;
  locked: boolean;
  stopLocked: boolean;
  onStop: () => void;
  onExit: () => void;
  onHalt: () => void;
  onReanchor: () => void;
}) {
  const stop = row.emergency_stop;
  const exitReady = stop?.status === "COMPLETED";
  const haltReady = row.risk_status === "HALTED" && stop === null;
  return (
    <section className="card">
      <h2>
        {row.account_name} <span className="muted">{row.mode}</span>
      </h2>
      <p>
        {row.risk_status} <StatusHelp id={riskStatusHelp(row.risk_status)} />
      </p>
      <p className="muted">
        Зміна статусу: {formatUtc(row.risk_status_changed_at_ms)} <FieldHelp id="column.risk.changed" />
      </p>
      <p>
        Капітал {formatText(row.equity?.equity ?? null)} <FieldHelp id="metric.equity" /> · баланс{" "}
        {formatText(row.equity?.wallet_balance ?? null)} <FieldHelp id="metric.wallet_balance" /> · нереалізований PnL{" "}
        {formatText(row.equity?.unrealized_pnl ?? null)} <FieldHelp id="metric.unrealized_pnl" />
      </p>
      <p>
        Просадка {formatText(row.equity?.drawdown_pct ?? null)} <FieldHelp id="metric.drawdown" /> · день{" "}
        {formatText(row.equity?.day_pnl_pct ?? null)} <FieldHelp id="metric.day_pnl" />
      </p>
      <p className="muted">
        Звірка: {formatUtc(row.last_reconcile_at_ms)} <FieldHelp id="column.risk.reconcile" />
      </p>
      {stop !== null ? (
        <p>
          Emergency Stop {stop.status} <StatusHelp id={emergencyRunHelp(stop.status)} /> · крок {stop.current_step} ·
          тригер {stop.trigger} <FieldHelp id="column.emergency.trigger" /> · з {formatUtc(stop.started_at_ms)}
          {stop.completed_at_ms !== null ? ` · завершено ${formatUtc(stop.completed_at_ms)}` : ""}
        </p>
      ) : (
        <p className="muted">Emergency Stop не активний.</p>
      )}
      <div className="row-controls">
        <button type="button" className="button-danger" disabled={stopLocked} onClick={onStop}>
          Зупинити акаунт
        </button>
        <FieldHelp id="action.emergency_stop" />
        <button type="button" disabled={locked || !exitReady} onClick={onExit}>
          Вийти з Emergency Stop
        </button>
        <FieldHelp id="action.exit_emergency_stop" />
        <button type="button" disabled={locked || !haltReady} onClick={onHalt}>
          Вийти з HALTED
        </button>
        <FieldHelp id="action.release_halt" />
        {stalled ? (
          <>
            <button type="button" disabled={locked} onClick={onReanchor}>
              Перезакріпити якорі
            </button>
            <FieldHelp id="action.reset_anchors" />
          </>
        ) : null}
      </div>
      {stop !== null && !exitReady ? (
        <p className="muted">Вихід з'явиться, коли статус запуску стане COMPLETED. Підтвердження до того не питаємо.</p>
      ) : null}
      {row.risk_status === "HALTED" && stop !== null ? (
        <p className="muted">HALTED знімається окремо, і лише після виходу з Emergency Stop.</p>
      ) : null}
    </section>
  );
}

function ProgressView({ progress }: { progress: Progress | null }) {
  if (progress === null || progress.run_id === null) return null;
  return (
    <section>
      <h2>
        Кроки <FieldHelp id="column.emergency.step" />
      </h2>
      <ol className="steps">
        {STEP_TITLES.map((title, index) => (
          <li key={title} data-current={progress.current_step === index + 1 ? "true" : "false"}>
            {title}
            {progress.current_step === index + 1 ? " — зараз" : ""}
          </li>
        ))}
      </ol>
      {progress.truncated ? <p className="muted">Показано останні 48 спроб.</p> : null}
      {progress.steps.length === 0 ? <p className="muted">Спроб у журналі ще немає.</p> : null}
      {progress.steps.length > 0 ? (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>
                  Крок <FieldHelp id="column.emergency.step" />
                </th>
                <th>
                  Спроба <FieldHelp id="column.emergency.attempt" />
                </th>
                <th>
                  Стан <FieldHelp id="column.emergency.status" />
                </th>
                <th>Код</th>
                <th>Початок</th>
                <th>Кінець</th>
              </tr>
            </thead>
            <tbody>
              {progress.steps.map((step) => (
                <tr key={`${step.step_no}-${step.attempt}`}>
                  <td>{step.step_no}</td>
                  <td>{step.attempt}</td>
                  <td>
                    {step.status} <StatusHelp id={emergencyStepHelp(step.status)} />
                  </td>
                  <td>{step.error ?? (step.status === "FAILED" ? "текст приховано" : "—")}</td>
                  <td>{formatUtc(step.started_at_ms)}</td>
                  <td>{formatUtc(step.finished_at_ms)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : null}
    </section>
  );
}

function Alerts({
  alerts,
  note,
  locked,
  session,
  onUnauthorized,
  onDone,
  onError,
}: {
  alerts: Alert[];
  note: string | null;
  locked: boolean;
  session: Session;
  onUnauthorized: () => void;
  onDone: () => void;
  onError: (text: string) => void;
}) {
  return (
    <section>
      <h2>
        Критичні сповіщення <FieldHelp id="action.ack_alert" />
      </h2>
      {note !== null ? <p className="muted">{note}</p> : null}
      {note === null && alerts.length === 0 ? <p className="muted">Активних критичних сповіщень немає.</p> : null}
      {alerts.length > 0 ? (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>
                  Ключ <FieldHelp id="column.alert.key" />
                </th>
                <th>
                  Текст <FieldHelp id="column.alert.text" />
                </th>
                <th>Повтори</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {alerts.map((alert) => (
                <tr key={alert.alert_id}>
                  <td>{alert.key}</td>
                  <td>{alert.text}</td>
                  <td>
                    {alert.deliveries} / {alert.occurrences}
                  </td>
                  <td>
                    {alert.acknowledged ? (
                      "підтверджено"
                    ) : (
                      <button
                        type="button"
                        disabled={locked}
                        onClick={() => {
                          void apiSend<Schemas["AlertAcknowledged"]>(
                            session,
                            "POST",
                            `/system/alerts/${encodeURIComponent(alert.alert_id)}/ack`,
                          )
                            .then(() => onDone())
                            .catch((caught: unknown) => {
                              if (caught instanceof ApiCallError && caught.status === 401) {
                                onUnauthorized();
                                return;
                              }
                              onError(messageOf(caught));
                            });
                        }}
                      >
                        Підтвердити
                      </button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : null}
    </section>
  );
}

function ActionDialog({
  action,
  onClose,
  onUnauthorized,
}: {
  action: Action;
  onClose: () => void;
  onUnauthorized: () => void;
}) {
  const titleId = useId();
  const help = resolveFieldHelp(action.helpId);
  const phraseRef = useRef<HTMLInputElement>(null);
  const cancelRef = useRef<HTMLButtonElement>(null);
  const [typed, setTyped] = useState("");
  const [token, setToken] = useState("");
  const [localError, setLocalError] = useState<string | null>(null);
  const [pending, setPending] = useState(false);
  const sent = useRef(false);
  const phraseReady = action.mode === "phrase" && normalizePhrase(typed) === normalizePhrase(action.phrase);
  const ready = action.mode === "stop" ? !pending : phraseReady && token.trim() !== "" && !pending;

  useEffect(() => {
    if (action.mode === "phrase") phraseRef.current?.focus();
    else cancelRef.current?.focus();
  }, [action.mode]);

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
    const work =
      action.mode === "stop"
        ? action.run()
        : action.run({
            "X-Confirm-Token": token.trim(),
            "X-Confirm-Phrase": encodeURIComponent(normalizePhrase(typed)),
          });
    void work
      .then(() => onClose())
      .catch((caught: unknown) => {
        sent.current = false;
        if (caught instanceof ApiCallError && caught.status === 401) {
          onUnauthorized();
          return;
        }
        setLocalError(messageOf(caught));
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
          {action.title} <FieldHelp id={action.helpId} />
        </h2>
        {help?.long !== undefined ? <p>{help.long}</p> : null}
        {help?.example !== undefined ? <p>{help.example}</p> : null}
        {help?.warning !== undefined ? <p className="banner banner--warn">{help.warning}</p> : null}
        {action.mode === "phrase" && action.fields.length > 0 ? (
          <p>
            Поля, які стають ризиковішими:{" "}
            {action.fields.map((name) => (
              <span key={name} className="chip">
                {name} <FieldHelp id={`risk.${name}`} />
              </span>
            ))}
          </p>
        ) : null}
        {localError !== null ? <p className="banner banner--error">{localError}</p> : null}
        {action.mode === "phrase" ? (
          <>
            <p>
              Введіть фразу точно: <strong>{action.phrase}</strong>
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
            <p className="muted">Токен лишається лише в цьому вікні і після команди стирається.</p>
          </>
        ) : null}
        <div className="row-controls">
          <button ref={cancelRef} type="button" onClick={onClose} disabled={pending}>
            Скасувати
          </button>
          <button
            type="button"
            className={action.mode === "stop" ? "button-danger" : undefined}
            disabled={!ready}
            onClick={submit}
          >
            {action.mode === "stop" ? action.confirmLabel : "Підтвердити"}
          </button>
        </div>
      </div>
    </div>
  );
}

function StatusHelp({ id }: { id: string | undefined }) {
  if (id === undefined) return null;
  return <FieldHelp id={id} />;
}

function emptyDraft(): Record<LimitKey, string> {
  const draft = {} as Record<LimitKey, string>;
  for (const field of LIMIT_FIELDS) {
    const value = fieldConstraints[field.help]?.default;
    draft[field.key] = value === undefined || value === null ? "" : String(value);
  }
  return draft;
}

function draftFrom(limits: Limits): Record<LimitKey, string> {
  const draft = {} as Record<LimitKey, string>;
  for (const field of LIMIT_FIELDS) {
    const value = limits[field.key];
    draft[field.key] = value === null || value === undefined ? "" : String(value);
  }
  return draft;
}

function limitBody(draft: Record<LimitKey, string>): Schemas["RiskLimitsIn"] | string {
  const decimal = (key: LimitKey): string | null => {
    const raw = draft[key].trim();
    return DECIMAL.test(raw) ? raw : null;
  };
  const integer = (key: LimitKey): number | null => {
    const raw = draft[key].trim();
    return INTEGER.test(raw) && raw.length <= 5 ? Number(raw) : null;
  };
  const riskPerTrade = decimal("risk_per_trade_pct");
  const leverage = decimal("max_leverage");
  const positions = integer("max_open_positions");
  const exposure = decimal("max_total_exposure_pct");
  const notional = decimal("max_notional_per_symbol_usd");
  const daily = decimal("daily_loss_limit_pct");
  const drawdown = decimal("max_drawdown_pct");
  const losses = integer("max_consecutive_losses");
  const cooldown = integer("cooldown_bars");
  const trades = integer("max_trades_per_day");
  const distance = decimal("min_liq_distance_sl_multiple");
  const slippage = decimal("max_slippage_bps");
  const equity = decimal("min_equity_usd");
  const fundingRaw = draft.max_funding_rate_abs.trim();
  const funding = fundingRaw === "" ? null : decimal("max_funding_rate_abs");
  if (
    riskPerTrade === null ||
    leverage === null ||
    exposure === null ||
    notional === null ||
    daily === null ||
    drawdown === null ||
    distance === null ||
    slippage === null ||
    equity === null ||
    (fundingRaw !== "" && funding === null)
  ) {
    return "Ліміт записується десятковим числом, наприклад 0.005. Порожнє поле не зберігається.";
  }
  if (positions === null || losses === null || cooldown === null || trades === null) {
    return "Кількість записується цілим числом, наприклад 3.";
  }
  return {
    risk_per_trade_pct: riskPerTrade,
    max_leverage: leverage,
    max_open_positions: positions,
    max_total_exposure_pct: exposure,
    max_notional_per_symbol_usd: notional,
    daily_loss_limit_pct: daily,
    max_drawdown_pct: drawdown,
    max_consecutive_losses: losses,
    cooldown_bars: cooldown,
    max_trades_per_day: trades,
    min_liq_distance_sl_multiple: distance,
    max_slippage_bps: slippage,
    min_equity_usd: equity,
    max_funding_rate_abs: funding,
  };
}

function liveValue(field: LimitField, raw: string): string | undefined {
  if (field.kind === "optional") return raw.trim();
  const text = raw.trim();
  return text === "" ? undefined : text;
}

function basisOf(equity: Equity | null): LiveBasis {
  if (equity === null) return {};
  return {
    sizingEquityUsd: smallerDecimal(equity.wallet_balance, equity.equity),
    dayStartEquityUsd: equity.day_start_equity,
    peakEquityUsd: equity.peak_equity,
  };
}

function snapshotsStalled(alerts: readonly Alert[], accountId: string): boolean {
  return alerts.some((alert) => alert.key.includes("equity_snapshots_stalled") && alert.key.includes(accountId));
}

function normalizePhrase(value: string): string {
  return value.trim().split(/\s+/u).filter((part) => part !== "").join(" ");
}

function messageOf(caught: unknown): string {
  if (!(caught instanceof ApiCallError)) return "Запит не виконано";
  if (caught.code === "CONFIRMATION_LOCKED" && isRecord(caught.details)) {
    const wait = caught.details.retry_after_ms;
    if (typeof wait === "number") return `${caught.message} Повтор через ${wait} мс.`;
  }
  return caught.message;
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

function releasedText(body: Schemas["EmergencyReleased"]): string {
  const left = body.left.length === 0 ? "" : ` Ботів ще в EMERGENCY_STOP: ${body.left.length}.`;
  return `Акаунт вийшов з Emergency Stop.${left} Боти, що зупинились, самі не стартують.`;
}

function releaseAllText(body: Schemas["EmergencyReleaseAllResult"]): string {
  return `Вийшли: ${body.released.length}. Відхилено: ${body.refused.length}. Пропущено: ${body.skipped.length}.`;
}

function savedText(body: Schemas["RiskConfigSaved"]): string {
  if (!body.changed) return "Ліміти збігаються з чинною версією. Нової версії немає.";
  return body.loosening
    ? `Збережено версію ${body.version}. Це послаблення, його записано в журнал.`
    : `Збережено версію ${body.version}.`;
}

function anchorsText(body: Schemas["RiskAnchorsOut"]): string {
  return `Якорі: пік ${body.peak_equity} USDT, початок дня ${body.day_start_equity} USDT.`;
}

function readAlerts(data: unknown): Alert[] | null {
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
