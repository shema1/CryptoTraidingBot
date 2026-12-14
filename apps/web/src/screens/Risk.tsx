// «Захист → Ризики»: the account's Risk Engine state, leaving HALTED, re-anchoring and the limits (T6.10).
// Emergency Stop and alerts have their own screens (T6.16).
import { useCallback, useEffect, useState } from "react";

import { ApiCallError, apiGet, type Schemas, type Session } from "../api/client";
import { ConfirmDialog } from "../confirm/ConfirmDialog";
import { useConfirmedCommands } from "../confirm/command";
import { asError, type UiError } from "../errors";
import { formatPercent, formatText, formatUsdt } from "../format";
import { FieldHelp } from "../help/FieldHelp";
import { formatLiveRisk, multiplyDecimal, smallerDecimal, type LiveBasis } from "../help/live";
import { fieldConstraints, helpEntries } from "../help/resolve";
import { emergencyRunHelp, riskStatusHelp } from "../labels";
import { useShell } from "../shell/context";
import { ErrorBanner } from "../ui/ErrorBanner";
import { ModeChip } from "../ui/ModeChip";
import { Empty, Loading, Running, SourceState } from "../ui/States";
import { Time } from "../ui/Time";
import { Word } from "../ui/Word";
import { AccountSelect, useRiskStatus, useSelectedAccount, type Risk } from "./protection/shared";

type Limits = Schemas["RiskLimitsOut"];
type LimitName = keyof Limits;
type Alert = Schemas["AlertItem"];
type Equity = Schemas["EquityOut"];
type Kind = "decimal" | "int" | "optional";

type LimitField = {
  name: LimitName;
  help: string;
  kind: Kind;
  // Written as a share of 1: the form shows the same number in percent next to it.
  fraction?: true;
};

type Draft = Record<LimitName, string>;

// The editable limits of one account, as loaded.
type LimitsForm = {
  accountId: string;
  draft: Draft;
  missing: boolean;
  version: number | null;
  loosening: boolean;
};

type Props = {
  session: Session;
  onUnauthorized: () => void;
};

const LIMIT_FIELDS: readonly LimitField[] = [
  { name: "risk_per_trade_pct", help: "risk.risk_per_trade_pct", kind: "decimal", fraction: true },
  { name: "max_leverage", help: "risk.max_leverage", kind: "decimal" },
  { name: "max_open_positions", help: "risk.max_open_positions", kind: "int" },
  { name: "max_total_exposure_pct", help: "risk.max_total_exposure_pct", kind: "decimal", fraction: true },
  { name: "max_notional_per_symbol_usd", help: "risk.max_notional_per_symbol_usd", kind: "decimal" },
  { name: "daily_loss_limit_pct", help: "risk.daily_loss_limit_pct", kind: "decimal", fraction: true },
  { name: "max_drawdown_pct", help: "risk.max_drawdown_pct", kind: "decimal", fraction: true },
  { name: "max_consecutive_losses", help: "risk.max_consecutive_losses", kind: "int" },
  { name: "cooldown_bars", help: "risk.cooldown_bars", kind: "int" },
  { name: "max_trades_per_day", help: "risk.max_trades_per_day", kind: "int" },
  { name: "min_liq_distance_sl_multiple", help: "risk.min_liq_distance_sl_multiple", kind: "decimal" },
  { name: "max_slippage_bps", help: "risk.max_slippage_bps", kind: "decimal" },
  { name: "min_equity_usd", help: "risk.min_equity_usd", kind: "decimal" },
  { name: "max_funding_rate_abs", help: "risk.max_funding_rate_abs", kind: "optional", fraction: true },
];

const DECIMAL = /^\d+(\.\d+)?$/u;
const INTEGER = /^[1-9]\d*$/u;

export function RiskScreen({ session, onUnauthorized }: Props) {
  const [tick, setTick] = useState(0);
  const [configTick, setConfigTick] = useState(0);
  const { allowed, stopTick, alerts } = useShell();
  const risks = useRiskStatus(session, onUnauthorized, tick + stopTick);
  const accounts = risks.data?.accounts ?? [];
  const { selected, choose } = useSelectedAccount(accounts);
  const accountId = selected?.account_id ?? null;
  const [loaded, setLoaded] = useState<LimitsForm | null>(null);
  const [configError, setConfigError] = useState<UiError | null>(null);
  const [error, setError] = useState<UiError | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const commands = useConfirmedCommands(session, onUnauthorized, (text) => {
    setNotice(null);
    setError(text);
  });
  // Never show (or save) the limits of the previously chosen account.
  const form = loaded !== null && loaded.accountId === accountId ? loaded : null;

  useEffect(() => {
    if (accountId === null) return;
    let stop = false;
    setConfigError(null);
    void apiGet<Schemas["RiskConfigOut"]>(session, `/risk/accounts/${accountId}/config`)
      .then((body) => {
        if (stop) return;
        setLoaded({
          accountId,
          draft: draftFrom(body.limits),
          missing: false,
          version: body.version,
          loosening: body.loosening,
        });
      })
      .catch((caught: unknown) => {
        if (stop) return;
        if (caught instanceof ApiCallError && caught.status === 401) {
          onUnauthorized();
          return;
        }
        if (caught instanceof ApiCallError && caught.code === "RISK_CONFIG_NOT_FOUND") {
          setLoaded({ accountId, draft: emptyDraft(), missing: true, version: null, loosening: false });
          return;
        }
        setConfigError(asError(caught, "Не вдалося прочитати ліміти"));
      });
    return () => {
      stop = true;
    };
  }, [session, accountId, configTick, onUnauthorized]);

  const basis = basisOf(selected?.equity ?? null);
  const stalled = selected !== null && snapshotsStalled(alerts ?? [], selected.account_id);

  const changed = useCallback((text: string, reloadConfig: boolean) => {
    setNotice(text);
    setError(null);
    setTick((value) => value + 1);
    if (reloadConfig) setConfigTick((value) => value + 1);
  }, []);

  function choosePicked(next: string) {
    choose(next);
    setNotice(null);
    setError(null);
  }

  function save(row: Risk, draft: Draft) {
    const body = limitBody(draft);
    if (typeof body === "string") {
      setError(body);
      return;
    }
    commands.send<Schemas["RiskConfigSaved"]>({
      // What the confirmation does: tightening never reaches the dialog.
      command: "loosen_limits",
      method: "PUT",
      path: `/risk/accounts/${row.account_id}/config`,
      body,
      title: `Зберегти ліміти: ${row.account_name}`,
      confirmTitle: `Послабити ліміти: ${row.account_name}`,
      helpId: "action.loosen_limits",
      facts: [`Акаунт: ${row.account_name} (${row.mode})`],
      done: (saved) => changed(`${row.account_name}: ${savedText(saved)}`, true),
    });
  }

  function anchors(row: Risk, command: "release_halt" | "reset_anchors") {
    const halt = command === "release_halt";
    commands.send<Schemas["RiskAnchorsOut"]>({
      command,
      method: "POST",
      path: `/risk/accounts/${row.account_id}/${halt ? "halt/release" : "anchors/reset"}`,
      title: `${halt ? "Вийти з HALTED" : "Перезакріпити якорі"}: ${row.account_name}`,
      helpId: halt ? "action.release_halt" : "action.reset_anchors",
      facts: [`Акаунт: ${row.account_name} (${row.mode})`],
      done: (body) => changed(anchorsText(body), false),
    });
  }

  return (
    <div className="stack">
      <h2>Ризики</h2>
      <ErrorBanner error={error} onDismiss={() => setError(null)} />
      {notice !== null ? (
        <p className="banner banner--ok" role="status">
          {notice}
        </p>
      ) : null}
      <Running title={commands.running} />
      <SourceState data={risks.data} error={risks.error} />
      {risks.data !== null && accounts.length === 0 ? (
        <Empty title="Акаунтів ще немає">
          Акаунт біржі поки створюється лише запитом до API: docs/runbooks/getting-started.md, розділ 2. Без лімітів
          нових входів немає.
        </Empty>
      ) : null}
      {selected !== null ? (
        <>
          <AccountSelect accounts={accounts} value={selected.account_id} onChange={choosePicked} />
          <AccountStatus
            row={selected}
            stalled={stalled}
            locked={commands.locked}
            haltAllowed={allowed("release_halt")}
            reanchorAllowed={allowed("reset_anchors")}
            onHalt={() => anchors(selected, "release_halt")}
            onReanchor={() => anchors(selected, "reset_anchors")}
          />
          <section>
            <h2>Ліміти</h2>
            <ErrorBanner error={configError} />
            {form === null && configError === null ? <Loading /> : null}
            {form !== null ? (
              <>
                {form.missing ? (
                  <p className="banner banner--warn">
                    Лімітів ще немає: нових входів немає. Перше збереження створить версію.
                  </p>
                ) : (
                  <p className="muted">
                    Версія {formatText(form.version === null ? null : String(form.version))}
                    {form.loosening ? " · ця версія була послабленням" : ""} <FieldHelp id="column.risk.version" />
                  </p>
                )}
                <p className="muted">Рядок «Зараз» — ілюстрація за капіталом зі знімка. Розмір ордера рахує Risk Engine.</p>
                <div className="limit-grid">
                  {LIMIT_FIELDS.map((field) => {
                    const value = form.draft[field.name];
                    const live = formatLiveRisk(field.help, liveValue(field, value), basis);
                    const percent = field.fraction === true ? percentOf(value) : null;
                    return (
                      <label key={field.name}>
                        <span className="label-line">
                          <span title={field.name}>{helpEntries[field.help]?.label ?? field.name}</span>{" "}
                          <FieldHelp id={field.help} value={liveValue(field, value) ?? ""} basis={basis} />
                        </span>
                        <input
                          type="text"
                          inputMode={field.kind === "int" ? "numeric" : "decimal"}
                          autoComplete="off"
                          spellCheck={false}
                          value={value}
                          onChange={(event) => {
                            const next = event.target.value;
                            setLoaded((current) =>
                              current === null
                                ? current
                                : { ...current, draft: { ...current.draft, [field.name]: next } },
                            );
                          }}
                        />
                        {percent !== null ? <span className="live">= {percent}</span> : null}
                        {live !== undefined ? <span className="live">{live}</span> : null}
                      </label>
                    );
                  })}
                </div>
                <div className="row-controls">
                  <button type="button" disabled={commands.locked} onClick={() => save(selected, form.draft)}>
                    Зберегти ліміти
                  </button>
                  <FieldHelp id="action.loosen_limits" />
                </div>
                <p className="muted">
                  Посилення зберігається одразу. Послаблення цей крок не підтверджує: бекенд відхилить його, і тоді
                  з'явиться діалог із фразою.
                </p>
              </>
            ) : null}
          </section>
        </>
      ) : null}
      {commands.prompt !== null ? (
        <ConfirmDialog prompt={commands.prompt} onClose={commands.close} onUnauthorized={onUnauthorized} />
      ) : null}
    </div>
  );
}

function AccountStatus({
  row,
  stalled,
  locked,
  onHalt,
  onReanchor,
  haltAllowed,
  reanchorAllowed,
}: {
  row: Risk;
  stalled: boolean;
  locked: boolean;
  onHalt: () => void;
  onReanchor: () => void;
  haltAllowed: boolean;
  reanchorAllowed: boolean;
}) {
  const stop = row.emergency_stop;
  const haltReady = row.risk_status === "HALTED" && stop === null;
  return (
    <section className="card">
      <h2>
        {row.account_name} <ModeChip mode={row.mode} />
      </h2>
      <p>
        <strong>
          <Word id={riskStatusHelp(row.risk_status)} code={row.risk_status} />
        </strong>
      </p>
      <p className="muted">
        Зміна стану: <Time ms={row.risk_status_changed_at_ms} /> <FieldHelp id="column.risk.changed" />
      </p>
      <p>
        Капітал {formatUsdt(row.equity?.equity)} <FieldHelp id="metric.equity" /> · баланс{" "}
        {formatUsdt(row.equity?.wallet_balance)} <FieldHelp id="metric.wallet_balance" /> · нереалізований PnL{" "}
        {formatUsdt(row.equity?.unrealized_pnl)} <FieldHelp id="metric.unrealized_pnl" />
      </p>
      <p>
        Просадка {formatPercent(row.equity?.drawdown_pct)} <FieldHelp id="metric.drawdown" /> · результат за день{" "}
        {formatPercent(row.equity?.day_pnl_pct)} <FieldHelp id="metric.day_pnl" />
      </p>
      <p className="muted">
        Звірка: <Time ms={row.last_reconcile_at_ms} /> <FieldHelp id="column.risk.reconcile" />
      </p>
      {stop !== null ? (
        <p className="banner banner--error">
          Emergency Stop: <Word id={emergencyRunHelp(stop.status)} code={stop.status} />. Кроки й вихід — у розділі
          «Emergency Stop».
        </p>
      ) : null}
      {row.risk_status === "HALTED" || stalled ? (
        <div className="row-controls">
          {row.risk_status === "HALTED" ? (
            <>
              <button type="button" disabled={locked || !haltReady || !haltAllowed} onClick={onHalt}>
                Вийти з HALTED
              </button>
              <FieldHelp id="action.release_halt" />
            </>
          ) : null}
          {stalled ? (
            <>
              <button type="button" disabled={locked || !reanchorAllowed} onClick={onReanchor}>
                Перезакріпити якорі
              </button>
              <FieldHelp id="action.reset_anchors" />
            </>
          ) : null}
        </div>
      ) : null}
      {row.risk_status === "HALTED" && stop !== null ? (
        <p className="muted">HALTED знімається окремо, і лише після виходу з Emergency Stop.</p>
      ) : null}
    </section>
  );
}

function emptyDraft(): Draft {
  const draft = {} as Draft;
  for (const field of LIMIT_FIELDS) {
    const value = fieldConstraints[field.help]?.default;
    draft[field.name] = value === undefined || value === null ? "" : String(value);
  }
  return draft;
}

function draftFrom(limits: Limits): Draft {
  const draft = {} as Draft;
  for (const field of LIMIT_FIELDS) {
    const value = limits[field.name];
    draft[field.name] = value === null || value === undefined ? "" : String(value);
  }
  return draft;
}

function limitBody(draft: Draft): Schemas["RiskLimitsIn"] | string {
  const decimal = (name: LimitName): string | null => {
    const raw = draft[name].trim();
    return DECIMAL.test(raw) ? raw : null;
  };
  const integer = (name: LimitName): number | null => {
    const raw = draft[name].trim();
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

// Exact, not rounded: a small limit must not read as «0 %».
function percentOf(raw: string): string | null {
  const text = raw.trim();
  if (!DECIMAL.test(text)) return null;
  const percent = multiplyDecimal(text, "100");
  return percent === undefined ? null : `${percent} %`;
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

function savedText(body: Schemas["RiskConfigSaved"]): string {
  if (!body.changed) return "Ліміти збігаються з чинною версією. Нової версії немає.";
  return body.loosening
    ? `Збережено версію ${body.version}. Це послаблення, його записано в журнал.`
    : `Збережено версію ${body.version}.`;
}

function anchorsText(body: Schemas["RiskAnchorsOut"]): string {
  return `Якорі: пік ${formatUsdt(body.peak_equity)}, початок дня ${formatUsdt(body.day_start_equity)}.`;
}
