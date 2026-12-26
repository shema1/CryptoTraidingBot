// ML Studio research (T6.13): the journal header, the list of studies with a verdict and the page of one study.
// Verdicts, stages, reasons, thresholds and pass/fail all come from the API (`GET /models/research…`); this screen
// only lays them out. Texts for codes live in help.uk.json, colors and short stage names are presentation.

import { useCallback, useEffect, useState } from "react";

import { ApiCallError, apiGet, type Schemas, type Session } from "../api/client";
import { usePolled } from "../api/usePolled";
import { ApproveModelDialog } from "../confirm/ApproveModelDialog";
import { asError, type UiError } from "../errors";
import { formatDecimal, formatPercent, formatUtc } from "../format";
import { ErrorBanner } from "../ui/ErrorBanner";
import { Empty, SourceState } from "../ui/States";
import { Time } from "../ui/Time";
import { Word, wordFor } from "../ui/Word";
import { FieldHelp } from "../help/FieldHelp";
import { codeHelp, modelStatusHelp, researchHelp, researchMetricHelp, researchText, trialStateHelp } from "../labels";

type ResearchList = Schemas["ResearchList"];
type Item = Schemas["ResearchItem"];
type Detail = Schemas["ResearchDetailOut"];
type Gate = Schemas["GateOut"];
type Metric = Schemas["MetricOut"];
type Reason = Schemas["ReasonOut"];
type Stage = Schemas["StageOut"];
type FoldPoint = Schemas["FoldPointOut"];
type EquityPoint = Schemas["EquityPointOut"];

type Common = {
  session: Session;
  onUnauthorized: () => void;
};

const VERDICT_LABEL: Record<string, string> = {
  REJECTED: "Відхилено",
  WAITING: "Чекає людини",
  BLOCKED: "Заблоковано",
  CANDIDATE: "Кандидат",
  APPROVED: "Затверджено",
  RETIRED: "Знято",
  RULE_BEATS_FLAT: "Правило краще за FLAT",
  NO_RULE_BEATS_FLAT: "Жодне правило не краще за FLAT",
};

// Color only. `RULE_BEATS_FLAT` is green but stays a different chip text from CANDIDATE/APPROVED: no DSR/PBO behind it.
const VERDICT_TONE: Record<string, string> = {
  REJECTED: "bad",
  WAITING: "wait",
  BLOCKED: "wait",
  CANDIDATE: "good",
  APPROVED: "good",
  RULE_BEATS_FLAT: "good",
  NO_RULE_BEATS_FLAT: "neutral",
  RETIRED: "neutral",
};

const STAGE_LABEL: Record<string, string> = {
  CATALOG: "Вибір правила",
  TRAINING: "Навчання",
  WALK_FORWARD: "Фолди walk-forward",
  G1: "Gate G1",
  HOLDOUT: "Hold-out",
  ADMISSION: "Допуск",
  CANDIDATE: "Кандидат",
  APPROVED: "Затверджена",
};

const STATUS_MARK: Record<string, string> = {
  PASSED: "✓",
  FAILED: "✗",
  WAITING: "…",
  BLOCKED: "⛔",
  NOT_REACHED: "·",
};

const STATUS_LABEL: Record<string, string> = {
  PASSED: "пройдено",
  FAILED: "не пройдено",
  WAITING: "чекає",
  BLOCKED: "заблоковано",
  NOT_REACHED: "не дійшли",
};

const METRIC_LABEL: Record<string, string> = {
  dsr: "DSR",
  pbo: "PBO",
  oos_trades: "Угод OOS",
  median_pf: "Медіанний PF фолдів",
  profitable_fold_share: "Частка прибуткових фолдів",
  evaluated_folds: "Оцінених фолдів",
  min_fold_trades: "Найменше угод у фолді",
  warmup_folds: "Фолдів прогріву",
  stress: "Стрес: витрати ×2",
  filter: "Фільтр кращий за правило",
  entry_rule: "Правило входу з минулих фолдів",
  cost_factor: "Базові витрати у фолдах",
  holdout_net_pf: "PF hold-out",
  holdout_trades: "Угод на hold-out",
  pf_lower_bound: "Нижня межа PF",
  max_drawdown_pct: "Просадка hold-out",
};

const COMPARE_MARK: Record<string, string> = { ge: "≥", gt: ">", lt: "<", le: "≤" };

// Metrics the API gives as a share of 1: shown in percent.
const FRACTION_METRICS = new Set(["profitable_fold_share", "max_drawdown_pct"]);

// ---- List ----------------------------------------------------------------------------------------------------

export function ResearchOverview({ session, onUnauthorized, onOpen }: Common & { onOpen: (id: string) => void }) {
  // The backend caches the list until the journal changes; a slow poll only notices new trials.
  const research = usePolled(
    useCallback(() => apiGet<ResearchList>(session, "/models/research"), [session]),
    onUnauthorized,
    "Не вдалося прочитати дослідження",
    { intervalMs: 15000 },
  );
  const list = research.data;

  return (
    <section className="stack">
      <JournalHeader list={list} />
      <h2>Дослідження</h2>
      <SourceState data={research.data} error={research.error} />
      {list !== null && list.items.length === 0 ? (
        <Empty title="У журналі ще немає досліджень">
          Дослідження з'являється після прогону з терміналу (<code>python -m app.ml.research</code>) або пошуку Optuna
          в «Інструментах» нижче.
        </Empty>
      ) : null}
      {list !== null && list.items.length > 0 ? (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>
                  Дослідження <FieldHelp id="column.research.name" />
                </th>
                <th>
                  Створено <FieldHelp id="column.research.created" />
                </th>
                <th>
                  Вердикт <FieldHelp id="column.research.verdict" />
                </th>
                <th>
                  Етапи <FieldHelp id="column.research.stages" />
                </th>
                <th>
                  Спроб <FieldHelp id="column.research.trial_count" />
                </th>
              </tr>
            </thead>
            <tbody>
              {list.items.map((item) => (
                <tr key={item.experiment_id}>
                  <td>
                    <button type="button" className="link-button" onClick={() => onOpen(item.experiment_id)}>
                      {researchName(item)}
                    </button>
                    <div className="muted">
                      {item.experiment_id} · {typeLabel(item)}
                    </div>
                  </td>
                  <td><Time ms={item.created_at_ms} /></td>
                  <td className="verdict-cell">
                    <VerdictChip verdict={item.verdict} />
                    <div>{verdictSentence(item)}</div>
                    {item.reasons.length > 1 ? (
                      <div className="muted">і ще причин: {item.reasons.length - 1}</div>
                    ) : null}
                  </td>
                  <td>
                    <StageStrip stages={item.stages} />
                  </td>
                  <td>{item.trial_count}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : null}
    </section>
  );
}

function JournalHeader({ list }: { list: ResearchList | null }) {
  const journal = list?.journal ?? null;
  return (
    <section className="cards">
      <article className="card">
        <h2>
          Спроб у журналі <FieldHelp id="ml.trial_count" />
        </h2>
        <div className="p big-number">{journal === null ? "—" : journal.trial_count}</div>
        <div className="p muted">
          Це N для DSR: кожна нова спроба, будь-якої лінії, підвищує планку для наступних. Число не зменшується.
        </div>
      </article>
      <article className="card">
        <h2>
          Моделей для торгівлі <FieldHelp id="metric.research.tradable_models" />
        </h2>
        <div className="p big-number">{journal === null ? "—" : journal.tradable_models}</div>
        <div className="p muted">
          З них для Live: {journal === null ? "—" : journal.approved_models}{" "}
          <FieldHelp id="metric.research.approved_models" />
        </div>
      </article>
      <article className="card">
        <h2>
          Досліджень <FieldHelp id="metric.research.experiment_count" />
        </h2>
        <div className="p big-number">{journal === null ? "—" : journal.experiment_count}</div>
        <div className="p muted">
          Відкриттів hold-out: {journal === null ? "—" : journal.holdout_openings}{" "}
          <FieldHelp id="ml.holdout_openings" />
        </div>
      </article>
    </section>
  );
}

// ---- One study -----------------------------------------------------------------------------------------------

export function ResearchPage({
  session,
  onUnauthorized,
  experimentId,
  onBack,
}: Common & { experimentId: string; onBack: () => void }) {
  const [detail, setDetail] = useState<Detail | null>(null);
  const [error, setError] = useState<UiError | null>(null);
  const [loadError, setLoadError] = useState<UiError | null>(null);
  const [loading, setLoading] = useState(false);
  const [checked, setChecked] = useState<Gate | null>(null);
  const [checking, setChecking] = useState<number | null>(null);
  const [approveVersion, setApproveVersion] = useState<string | null>(null);

  const fail = useCallback(
    (caught: unknown, fallback: string) => {
      if (caught instanceof ApiCallError && caught.status === 401) {
        onUnauthorized();
        return;
      }
      setError(asError(caught, fallback));
    },
    [onUnauthorized],
  );

  const load = useCallback(() => {
    setLoading(true);
    return apiGet<Detail>(session, `/models/research/${encodeURIComponent(experimentId)}`)
      .then((body) => {
        setDetail(body);
        setLoadError(null);
      })
      .catch((caught: unknown) => {
        if (caught instanceof ApiCallError && caught.status === 401) {
          onUnauthorized();
          return;
        }
        setLoadError(asError(caught, "Не вдалося прочитати дослідження"));
      })
      .finally(() => setLoading(false));
  }, [session, experimentId, onUnauthorized]);

  useEffect(() => {
    setDetail(null);
    setLoadError(null);
    setChecked(null);
    void load();
  }, [load]);

  const checkGate = (trialId: number) => {
    setChecking(trialId);
    const path = `/models/research/${encodeURIComponent(experimentId)}/trials/${encodeURIComponent(String(trialId))}/gate`;
    void apiGet<Gate>(session, path)
      .then((body) => {
        setChecked(body);
        setError(null);
      })
      .catch((caught: unknown) => fail(caught, "Не вдалося порахувати G1"))
      .finally(() => setChecking(null));
  };

  const item = detail?.item ?? null;
  return (
    <div className="stack">
      <div className="row-controls">
        <button type="button" onClick={onBack}>
          ← Усі дослідження
        </button>
        <button type="button" disabled={loading} onClick={() => void load()}>
          {loading ? "Оновлення…" : "Оновити"}
        </button>
      </div>
      <ErrorBanner error={error} onDismiss={() => setError(null)} />
      <SourceState data={detail} error={loadError} />
      {detail === null || item === null ? (
        loadError === null ? (
          <div className="p muted">Рахую вердикт…</div>
        ) : null
      ) : (
        <>
          <header>
            <h2>{researchName(item)}</h2>
            <div className="p muted">
              {item.experiment_id} · {typeLabel(item)} · створено <Time ms={item.created_at_ms} /> · спроб{" "}
              {item.trial_count} <FieldHelp id="column.research.trial_count" />
            </div>
          </header>

          <VerdictBox item={item} />
          <Funnel stages={item.stages} />

          {item.kind === "catalog" ? <CatalogRules detail={detail} /> : null}

          {detail.gate !== null ? (
            <section className="stack">
              <h3>
                Gate G1 · спроба №{detail.gate.trial_no}{" "}
                {item.trial_selection !== null ? (
                  <span className="muted">
                    ({selectionLabel(item.trial_selection)}{" "}
                    <StatusHelp id={researchHelp("selection", item.trial_selection)} />)
                  </span>
                ) : null}
              </h3>
              <GateView gate={detail.gate} />
            </section>
          ) : null}

          {detail.folds.length > 0 ? <FoldsSection folds={detail.folds} /> : null}
          {item.kind === "model" ? <EquitySection points={detail.equity} /> : null}

          {detail.admission.length > 0 ? (
            <section className="stack">
              <h3>
                Допуск на hold-out <FieldHelp id="status.research.stage.ADMISSION" />
              </h3>
              <MetricTable metrics={detail.admission} />
            </section>
          ) : null}

          <section>
            <h3>
              Hold-out <FieldHelp id="column.research.holdout" />
            </h3>
            {detail.holdout_from_ms === null ? (
              <div className="p muted">Розбивки hold-out в експерименті немає.</div>
            ) : (
              <div className="p">
                <Time ms={detail.holdout_from_ms} /> — <Time ms={detail.holdout_to_ms} /> · відкривали{" "}
                {detail.segment_openings} з {detail.opening_limit} <FieldHelp id="ml.holdout_openings" />
              </div>
            )}
          </section>

          {item.kind === "model" ? (
            <section className="stack">
              <h3>Спроби дослідження</h3>
              <div className="table-wrap">
                <table>
                  <thead>
                    <tr>
                      <th>
                        № <FieldHelp id="column.ml.trial" />
                      </th>
                      <th>Стан</th>
                      <th>Метрика Optuna</th>
                      <th>Записано</th>
                      <th>
                        G1 <FieldHelp id="ml.research.check_g1" />
                      </th>
                    </tr>
                  </thead>
                  <tbody>
                    {detail.trials.map((trial) => (
                      <tr key={trial.id}>
                        <td>
                          {trial.trial_no}
                          {trial.id === item.trial_id ? <span className="muted"> · за нею судять</span> : null}
                        </td>
                        <td>
                          <Word id={trialStateHelp(trial.state)} code={trial.state} />
                          {trial.invalidated ? <span className="muted"> · недійсна</span> : null}
                          {trial.baseline ? <span className="muted"> · бейзлайн</span> : null}
                        </td>
                        <td>{formatDecimal(trial.optuna_value, 4)}</td>
                        <td><Time ms={trial.created_at_ms} /></td>
                        <td>
                          <button
                            type="button"
                            className="small-button"
                            disabled={checking !== null}
                            onClick={() => checkGate(trial.id)}
                          >
                            {checking === trial.id ? "Рахую…" : "Перевірити G1"}
                          </button>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              {checked !== null ? (
                <article className="card stack">
                  <h4>
                    G1 спроби №{checked.trial_no} на поточному журналі{" "}
                    <button type="button" className="small-button" onClick={() => setChecked(null)}>
                      Сховати
                    </button>
                  </h4>
                  <StageStrip stages={checked.stages} />
                  <ReasonList reasons={checked.reasons} empty="G1 пройдено на порогах ТЗ." />
                  <GateView gate={checked} />
                </article>
              ) : null}
            </section>
          ) : null}

          {detail.models.length > 0 ? (
            <section className="stack">
              <h3>Моделі дослідження</h3>
              <div className="table-wrap">
                <table>
                  <thead>
                    <tr>
                      <th>Версія</th>
                      <th>Статус</th>
                      <th>Перенавчена з</th>
                      <th>Створено</th>
                      <th />
                    </tr>
                  </thead>
                  <tbody>
                    {detail.models.map((model) => (
                      <tr key={model.model_version}>
                        <td>{model.model_version}</td>
                        <td>
                          <Word id={modelStatusHelp(model.status)} code={model.status} />
                          {model.trial_invalidated ? <span className="muted"> · недійсна спроба, не торгує</span> : null}
                        </td>
                        <td>{model.validated_by ?? "—"}</td>
                        <td><Time ms={model.created_at_ms} /></td>
                        <td>
                          {model.status === "CANDIDATE" && !model.trial_invalidated && item.label_type !== "direct" ? (
                            <button type="button" onClick={() => setApproveVersion(model.model_version)}>
                              Затвердити <FieldHelp id="action.approve_model" />
                            </button>
                          ) : null}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              {detail.models.some((model) => model.status === "CANDIDATE" && !model.trial_invalidated) ? (
                <div className="p muted">{researchText("reason", "APPROVAL_PENDING")}</div>
              ) : null}
            </section>
          ) : null}

          <details className="card">
            <summary>
              Технічні деталі <FieldHelp id="column.research.params" />
            </summary>
            <pre className="params">{JSON.stringify(detail.params, null, 2)}</pre>
          </details>
        </>
      )}
      {approveVersion !== null ? (
        <ApproveModelDialog
          session={session}
          version={approveVersion}
          onClose={() => setApproveVersion(null)}
          onDone={() => {
            setApproveVersion(null);
            void load();
          }}
          onError={(caught) => fail(caught, "Команда не виконалась")}
        />
      ) : null}
    </div>
  );
}

function VerdictBox({ item }: { item: Item }) {
  return (
    <section className={`verdict-box verdict-box--${VERDICT_TONE[item.verdict] ?? "neutral"}`}>
      <div className="p verdict-line">
        <VerdictChip verdict={item.verdict} /> {verdictSentence(item)}
        {item.reasons[0]?.detail ? <span className="muted"> ({item.reasons[0].detail})</span> : null}
      </div>
      {item.stopped_at !== null ? (
        <div className="p muted">
          Зупинилось на етапі: {STAGE_LABEL[item.stopped_at] ?? item.stopped_at}{" "}
          <StatusHelp id={researchHelp("stage", item.stopped_at)} />
        </div>
      ) : null}
      {item.reasons.length > 1 ? (
        <details>
          <summary>Усі причини ({item.reasons.length})</summary>
          <ReasonList reasons={item.reasons} empty="" />
        </details>
      ) : null}
    </section>
  );
}

function ReasonList({ reasons, empty }: { reasons: Reason[]; empty: string }) {
  if (reasons.length === 0) return empty === "" ? null : <div className="p muted">{empty}</div>;
  return (
    <ul className="reasons">
      {reasons.map((reason, index) => (
        <li key={`${reason.code}-${index}`}>
          <span title={`Код: ${reason.code}`}>{researchText("reason", reason.code)}</span>{" "}
          <StatusHelp id={researchHelp("reason", reason.code)} />
          {reason.detail !== null ? <div className="muted">{reason.detail}</div> : null}
        </li>
      ))}
    </ul>
  );
}

function Funnel({ stages }: { stages: Stage[] }) {
  return (
    <section>
      <h3>Етапи</h3>
      <ol className="funnel">
        {stages.map((stage) => (
          <li key={stage.stage} data-status={stage.status}>
            <span className="funnel-mark" aria-hidden="true">
              {STATUS_MARK[stage.status] ?? "?"}
            </span>
            <span>
              {STAGE_LABEL[stage.stage] ?? stage.stage} <StatusHelp id={researchHelp("stage", stage.stage)} />
            </span>
            <span className="muted">
              {STATUS_LABEL[stage.status] ?? stage.status}{" "}
              <StatusHelp id={researchHelp("stage_status", stage.status)} />
            </span>
          </li>
        ))}
      </ol>
    </section>
  );
}

function GateView({ gate }: { gate: Gate }) {
  return (
    <div className="stack">
      <div className="p muted">
        {gate.from_opening ? (
          <>
            Знімок відкриття hold-out, N на той момент: {gate.n_trials ?? "—"}{" "}
            <FieldHelp id="status.research.gate.snapshot" />
          </>
        ) : (
          <>
            Пораховано зараз, N = {gate.n_trials ?? "—"} (усі спроби журналу){" "}
            <FieldHelp id="status.research.gate.current" />
          </>
        )}
      </div>
      {gate.metrics.length > 0 ? <MetricTable metrics={gate.metrics} /> : null}
      {gate.comparison !== null ? <ComparisonTable comparison={gate.comparison} /> : null}
    </div>
  );
}

function MetricTable({ metrics }: { metrics: Metric[] }) {
  return (
    <div className="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Показник</th>
            <th>Значення</th>
            <th>Поріг ТЗ</th>
            <th>Результат</th>
          </tr>
        </thead>
        <tbody>
          {metrics.map((metric) => (
            <tr key={metric.key} data-passed={passedKey(metric.passed)}>
              <td>
                {METRIC_LABEL[metric.key] ?? metric.key} <StatusHelp id={researchMetricHelp(metric.key)} />
              </td>
              <td>{metricValue(metric)}</td>
              <td>
                {metric.threshold === null
                  ? "—"
                  : `${COMPARE_MARK[metric.compare ?? ""] ?? ""} ${
                      FRACTION_METRICS.has(metric.key) ? formatPercent(metric.threshold) : formatDecimal(metric.threshold, 4)
                    }`}
              </td>
              <td className="passed-cell">{passedText(metric.passed)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function ComparisonTable({ comparison }: { comparison: NonNullable<Gate["comparison"]> }) {
  const rows: [string, string, string | null][] = [
    ["Спроба (оцінені фолди)", "column.research.model_net", comparison.model_net_usd],
    ["Правило без фільтра", "column.research.unfiltered_net", comparison.unfiltered_net_usd],
    ["Правило на оцінених сигналах", "column.research.scored_unfiltered_net", comparison.scored_unfiltered_net_usd],
    ["Завжди FLAT", "column.research.flat_net", comparison.flat_net_usd],
    ["Стрес: витрати ×2", "column.research.stress_net", comparison.stress_net_usd],
  ];
  return (
    <div className="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Порівняння</th>
            <th>Чистий результат, USDT</th>
          </tr>
        </thead>
        <tbody>
          {rows.map(([label, help, value]) => (
            <tr key={help}>
              <td>
                {label} <FieldHelp id={help} />
              </td>
              <td className={signClass(value)}>{formatDecimal(value, 2)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function CatalogRules({ detail }: { detail: Detail }) {
  return (
    <section className="stack">
      <h3>
        Правила каталогу <FieldHelp id="status.research.stage.CATALOG" />
      </h3>
      <div className="p muted">
        Це вибір правила для наступного кроку, а не перевірка моделі: DSR, PBO і G1 тут не рахуються.
      </div>
      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Правило</th>
              <th>
                Угод <FieldHelp id="column.research.rule_trades" />
              </th>
              <th>
                Сума, USDT <FieldHelp id="column.research.rule_total" />
              </th>
              <th>
                Медіана фолдів, USDT <FieldHelp id="column.research.rule_median" />
              </th>
              <th>
                Обрано <FieldHelp id="column.research.beats_flat" />
              </th>
            </tr>
          </thead>
          <tbody>
            {detail.rules.map((rule) => (
              <tr key={rule.trial_id}>
                <td>
                  {wordFor(codeHelp("strategy", rule.name), rule.name)}
                  {rule.baseline ? <span className="muted"> · бейзлайн</span> : null}
                  <div className="muted">{paramsText(rule.params)}</div>
                </td>
                <td>{rule.n_trades ?? "—"}</td>
                <td className={signClass(rule.total_net_usd)}>{formatDecimal(rule.total_net_usd, 2)}</td>
                <td className={signClass(rule.median_fold_net_usd)}>{formatDecimal(rule.median_fold_net_usd, 2)}</td>
                <td>
                  {rule.selected ? "обрано" : "—"}
                  {rule.selected && rule.beats_flat === true ? " · краще за FLAT" : null}
                  {rule.selected && rule.beats_flat === false ? " · не краще за FLAT" : null}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}

// ---- Charts: geometry only (JS numbers for drawing); the numbers shown as text stay the API's strings. --------

const CHART_W = 640;
const CHART_H = 200;
const PAD_L = 56;
const PAD_B = 22;
const PAD_T = 10;

function FoldsSection({ folds }: { folds: FoldPoint[] }) {
  return (
    <section className="stack">
      <h3>
        Результат по фолдах <FieldHelp id="chart.research.folds" />
      </h3>
      <FoldChart folds={folds} />
      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              <th>
                Фолд <FieldHelp id="column.ml.fold" />
              </th>
              <th>
                Відрізок (UTC) <FieldHelp id="column.research.fold_period" />
              </th>
              <th>Угод</th>
              <th>Результат, USDT</th>
              <th>
                PF <FieldHelp id="metric.profit_factor" />
              </th>
              <th>
                Без фільтра, USDT <FieldHelp id="column.research.unfiltered_net" />
              </th>
            </tr>
          </thead>
          <tbody>
            {folds.map((fold) => (
              <tr key={fold.fold_index} className={fold.warmup ? "muted" : undefined}>
                <td>
                  {fold.fold_index}
                  {fold.warmup ? " · прогрів" : ""}
                </td>
                <td>
                  {formatUtc(fold.test_start_ms).slice(0, 10)} — {formatUtc(fold.test_end_ms).slice(0, 10)}
                </td>
                <td>
                  {fold.n_trades}
                  {fold.below_min_trades ? <span className="sign-bad"> · замало після подовження</span> : null}
                </td>
                <td className={signClass(fold.net_usd)}>{formatDecimal(fold.net_usd, 2)}</td>
                <td>{formatDecimal(fold.profit_factor, 3)}</td>
                <td className={signClass(fold.unfiltered_net_usd)}>{formatDecimal(fold.unfiltered_net_usd, 2)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}

function FoldChart({ folds }: { folds: FoldPoint[] }) {
  const values = folds.flatMap((fold) => [num(fold.net_usd), num(fold.unfiltered_net_usd)]);
  const span = Math.max(1, ...values.map((value) => Math.abs(value ?? 0)));
  const hasNeg = values.some((value) => (value ?? 0) < 0);
  const hasPos = values.some((value) => (value ?? 0) > 0) || !hasNeg;
  const top = hasPos ? span : 0;
  const bottom = hasNeg ? -span : 0;
  const plotH = CHART_H - PAD_T - PAD_B;
  const y = (value: number) => PAD_T + ((top - value) / (top - bottom)) * plotH;
  const slot = (CHART_W - PAD_L) / Math.max(1, folds.length);
  const bar = Math.max(2, slot * 0.36);
  return (
    <svg
      className="research-chart"
      viewBox={`0 0 ${CHART_W} ${CHART_H}`}
      role="img"
      aria-label="Чистий результат торгового символу по фолдах walk-forward, USDT"
    >
      <text x={PAD_L - 6} y={y(top) + 4} textAnchor="end" className="axis">
        {formatDecimal(String(top), 0)}
      </text>
      <text x={PAD_L - 6} y={y(bottom)} textAnchor="end" className="axis">
        {formatDecimal(String(bottom), 0)}
      </text>
      <line x1={PAD_L} x2={CHART_W} y1={y(0)} y2={y(0)} className="zero" />
      {folds.map((fold, index) => {
        const x = PAD_L + index * slot + slot * 0.1;
        const value = num(fold.net_usd) ?? 0;
        const other = num(fold.unfiltered_net_usd);
        const tone = fold.warmup ? "bar--warmup" : value > 0 ? "bar--good" : value < 0 ? "bar--bad" : "bar--zero";
        return (
          <g key={fold.fold_index}>
            <rect
              x={x}
              width={bar}
              y={Math.min(y(value), y(0))}
              height={Math.max(1, Math.abs(y(value) - y(0)))}
              className={tone}
            >
              <title>
                Фолд {fold.fold_index}: {formatDecimal(fold.net_usd, 2)} USDT, угод {fold.n_trades}
                {fold.warmup ? " (прогрів)" : ""}
              </title>
            </rect>
            {other !== null ? (
              <rect
                x={x + bar + 2}
                width={bar}
                y={Math.min(y(other), y(0))}
                height={Math.max(1, Math.abs(y(other) - y(0)))}
                className="bar--outline"
              >
                <title>
                  Фолд {fold.fold_index}, правило без фільтра: {formatDecimal(fold.unfiltered_net_usd, 2)} USDT
                </title>
              </rect>
            ) : null}
            <text x={x + bar} y={CHART_H - 6} textAnchor="middle" className="axis">
              {fold.fold_index}
            </text>
          </g>
        );
      })}
    </svg>
  );
}

function EquitySection({ points }: { points: EquityPoint[] }) {
  return (
    <section className="stack">
      <h3>
        Крива капіталу walk-forward, R <FieldHelp id="chart.research.equity" />{" "}
        <FieldHelp id="metric.r" />
      </h3>
      {points.length === 0 ? (
        <div className="p muted">Угод торгового символу немає — кривої немає.</div>
      ) : (
        <>
          <EquityChart points={points} />
          <div className="p muted">
            Угод: {points.length} · підсумок {formatDecimal(points[points.length - 1]?.cum_r, 2)} R ·{" "}
            <Time ms={points[0]?.entry_ms ?? null} /> — <Time ms={points[points.length - 1]?.entry_ms ?? null} />
          </div>
        </>
      )}
    </section>
  );
}

function EquityChart({ points }: { points: EquityPoint[] }) {
  const xs = points.map((point) => point.entry_ms);
  const ys = points.map((point) => num(point.cum_r) ?? 0);
  const minX = Math.min(...xs);
  const maxX = Math.max(...xs);
  const top = Math.max(0, ...ys);
  const bottom = Math.min(0, ...ys);
  const range = top - bottom || 1;
  const plotH = CHART_H - PAD_T - PAD_B;
  const x = (ms: number) => PAD_L + (maxX === minX ? 0 : ((ms - minX) / (maxX - minX)) * (CHART_W - PAD_L - 4));
  const y = (value: number) => PAD_T + ((top - value) / range) * plotH;
  const path = points.map((point, index) => `${x(point.entry_ms)},${y(ys[index] ?? 0)}`).join(" ");
  return (
    <svg
      className="research-chart"
      viewBox={`0 0 ${CHART_W} ${CHART_H}`}
      role="img"
      aria-label="Крива капіталу walk-forward у R"
    >
      <text x={PAD_L - 6} y={y(top) + 4} textAnchor="end" className="axis">
        {formatDecimal(String(top), 1)}
      </text>
      <text x={PAD_L - 6} y={y(bottom)} textAnchor="end" className="axis">
        {formatDecimal(String(bottom), 1)}
      </text>
      <line x1={PAD_L} x2={CHART_W} y1={y(0)} y2={y(0)} className="zero" />
      <polyline points={path} className="equity-line" />
      <text x={PAD_L} y={CHART_H - 6} className="axis">
        {formatUtc(minX).slice(0, 10)}
      </text>
      <text x={CHART_W - 4} y={CHART_H - 6} textAnchor="end" className="axis">
        {formatUtc(maxX).slice(0, 10)}
      </text>
    </svg>
  );
}

// ---- Small pieces --------------------------------------------------------------------------------------------

function VerdictChip({ verdict }: { verdict: string }) {
  return (
    <span className={`verdict verdict--${VERDICT_TONE[verdict] ?? "neutral"}`}>
      {VERDICT_LABEL[verdict] ?? verdict} <StatusHelp id={researchHelp("verdict", verdict)} />
    </span>
  );
}

function StageStrip({ stages }: { stages: Stage[] }) {
  return (
    <ol className="stage-strip" aria-label="Етапи дослідження">
      {stages.map((stage) => {
        const label = `${STAGE_LABEL[stage.stage] ?? stage.stage}: ${STATUS_LABEL[stage.status] ?? stage.status}`;
        return (
          <li key={stage.stage} data-status={stage.status} title={label} aria-label={label}>
            {STATUS_MARK[stage.status] ?? "?"}
          </li>
        );
      })}
    </ol>
  );
}

function StatusHelp({ id }: { id: string | undefined }) {
  if (id === undefined) return null;
  return <FieldHelp id={id} />;
}

function verdictSentence(item: Item): string {
  const first = item.reasons[0];
  if (first !== undefined) return researchText("reason", first.code);
  return researchText("verdict", item.verdict);
}

function researchName(item: Item): string {
  const symbol = item.research_line.replace(/:USDT$/u, "");
  if (item.kind === "catalog") {
    const chosen = selectedNames(item.rule);
    return `${symbol} · вибір правила${chosen === "" ? "" : ` (обрано ${chosen})`} · ${item.timeframe}`;
  }
  const rule =
    typeof item.rule.name === "string"
      ? wordFor(codeHelp("strategy", item.rule.name), item.rule.name)
      : item.label_type === "direct"
        ? "без правила"
        : "—";
  return `${symbol} · ${rule} · ${item.timeframe} · ${labelTypeWord(item.label_type)}`;
}

function typeLabel(item: Item): string {
  const base = item.kind === "catalog" ? "каталог правил" : labelTypeWord(item.label_type);
  const stage = item.stage !== null ? ` · ${item.stage}` : "";
  return `${base}${item.optuna ? " · Optuna" : ""}${stage}`;
}

function labelTypeWord(labelType: string): string {
  return wordFor(codeHelp("label_type", labelType), labelType);
}

function selectedNames(rule: Record<string, unknown>): string {
  const selected = rule.selected;
  if (!Array.isArray(selected)) return "";
  return selected
    .map((entry: unknown) =>
      typeof entry === "object" && entry !== null && typeof (entry as { name?: unknown }).name === "string"
        ? wordFor(codeHelp("strategy", (entry as { name: string }).name), (entry as { name: string }).name)
        : "",
    )
    .filter((name) => name !== "")
    .join(", ");
}

function selectionLabel(selection: string): string {
  if (selection === "opening") return "нею відкрили hold-out";
  if (selection === "only") return "єдина придатна";
  if (selection === "optuna_best") return "найкраща в пошуку Optuna";
  if (selection === "latest") return "остання придатна";
  return selection;
}

function paramsText(params: Record<string, unknown>): string {
  const entries = Object.entries(params);
  if (entries.length === 0) return "";
  return entries.map(([key, value]) => `${key}=${typeof value === "object" ? JSON.stringify(value) : String(value)}`).join(", ");
}

function metricValue(metric: Metric): string {
  if (metric.unbounded) return "∞";
  if (metric.flag !== null) return metric.flag ? "так" : "ні";
  if (metric.value === null) return "—";
  return FRACTION_METRICS.has(metric.key) ? formatPercent(metric.value) : formatDecimal(metric.value, 4);
}

function passedText(passed: boolean | null): string {
  if (passed === true) return "✓ пройдено";
  if (passed === false) return "✗ не пройдено";
  return "—";
}

function passedKey(passed: boolean | null): string {
  if (passed === true) return "yes";
  if (passed === false) return "no";
  return "na";
}

function signClass(value: string | null | undefined): string | undefined {
  const number = num(value);
  if (number === null || number === 0) return undefined;
  return number > 0 ? "sign-good" : "sign-bad";
}

function num(value: string | null | undefined): number | null {
  if (value === null || value === undefined || value === "") return null;
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}
