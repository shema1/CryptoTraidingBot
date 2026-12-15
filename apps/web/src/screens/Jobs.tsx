// Дані · Задачі (b3-ui.md section 5, Е1, Е2; T6.18): the worker's jobs, their progress and result, what may be
// done with each (the backend's `actions`), the state of the worker and the collector, and enqueueing a backfill or
// the order flow after its price. Nothing here is computed: actions, the price, the process state and the kinds the
// worker knows come from the API. Jobs that write to the trial journal are read only, with a link to ML Studio.
import { useCallback, useEffect, useState } from "react";

import { ApiCallError, apiGet, apiSend, type Schemas, type Session } from "../api/client";
import { openUiSocket } from "../api/socket";
import { usePolled, type Polled } from "../api/usePolled";
import { asError, type UiError } from "../errors";
import { DAY_MS, formatPercent, formatSpan, formatUtcDay, utcDayStartMs } from "../format";
import { FieldHelp } from "../help/FieldHelp";
import { jobHelp, jobStatusHelp } from "../labels";
import { useShell } from "../shell/context";
import { ErrorBanner } from "../ui/ErrorBanner";
import { Empty, Running, SourceState } from "../ui/States";
import { Time } from "../ui/Time";
import { Word, wordFor } from "../ui/Word";

type Job = Schemas["JobOut"];
type Page = Schemas["JobPage"];
type Processes = Schemas["ProcessesResponse"];
type Process = Schemas["ProcessOut"];
type Estimate = Schemas["OrderFlowEstimateOut"];
type BackfillQueued = Schemas["BackfillQueued"];
type OrderFlowQueued = Schemas["OrderFlowQueued"];

const PAGE_LIMIT = 200;
const JOB_STATUSES = ["QUEUED", "RUNNING", "DONE", "FAILED", "CANCELED"] as const;
// The price reads the database; it does not need the 5 s pace of the list.
const ESTIMATE_POLL_MS = 30_000;

// The kinds each enqueue creates (the API description of the endpoint), for the "worker does not know" warning.
const BACKFILL_KINDS = ["backfill_candles", "backfill_derivatives"] as const;
const ORDER_FLOW_KINDS = ["backfill_order_flow"] as const;
const ORDER_FLOW_KIND = "backfill_order_flow";
const OPTUNA_KIND = "optuna_meta";

const WORKER_COMMAND = "cd apps/backend && uv run python -m app.jobs.worker";
const COLLECTOR_COMMAND = "cd apps/backend && uv run python -m app.data.collector";

type Props = {
  session: Session;
  onUnauthorized: () => void;
};

export function JobsScreen({ session, onUnauthorized }: Props) {
  const { allowed, openScreen } = useShell();
  const [status, setStatus] = useState("");
  const [running, setRunning] = useState<string | null>(null);
  const [error, setError] = useState<UiError | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [estimateTick, setEstimateTick] = useState(0);

  const jobs = usePolled(
    useCallback(() => apiGet<Page>(session, jobsPath(status)), [session, status]),
    onUnauthorized,
    "Не вдалося прочитати задачі",
  );
  const processes = usePolled(
    useCallback(() => apiGet<Processes>(session, "/system/processes"), [session]),
    onUnauthorized,
    "Не вдалося перевірити стан процесів",
  );
  const updateJobs = jobs.update;

  useEffect(() => {
    let stop = false;
    const close = openUiSocket(
      session,
      ["jobs"],
      (channel, data) => {
        if (channel !== "jobs" || !isJob(data)) return;
        updateJobs((page) => apply(page, data, status));
      },
      () => {
        if (!stop) onUnauthorized();
      },
    );
    return () => {
      stop = true;
      close();
    };
  }, [session, onUnauthorized, status, updateJobs]);

  const fail = (caught: unknown) => {
    if (caught instanceof ApiCallError && caught.status === 401) {
      onUnauthorized();
      return;
    }
    setError(asError(caught, "Команда не виконалась"));
  };

  const command = (job: Job, action: "cancel" | "restart") => {
    setRunning(action === "cancel" ? "скасування задачі" : "перезапуск задачі");
    setNotice(null);
    void apiSend<Job>(session, "POST", `/jobs/${job.id}/${action}`)
      .then((answer) => {
        updateJobs((page) => apply(page, answer, status));
        setError(null);
        setEstimateTick((tick) => tick + 1);
      })
      .catch(fail)
      .finally(() => setRunning(null));
  };

  const enqueueBackfill = () => {
    setRunning("постановка докачування");
    setNotice(null);
    void apiSend<BackfillQueued>(session, "POST", "/data/backfill")
      .then((answer) => {
        setError(null);
        setNotice(
          `Докачування від ${formatUtcDay(answer.start_ms)} (UTC) у черзі: свічки й funding — ` +
            `${answer.candle_symbols.join(", ")}; деривативи — ${answer.derivative_symbols.join(", ")}. ` +
            "Якщо така задача вже була активна, це вона.",
        );
      })
      .catch(fail)
      .finally(() => setRunning(null));
  };

  const enqueueOrderFlow = (body: Schemas["OrderFlowIn"]) => {
    setRunning("постановка потоку ордерів");
    setNotice(null);
    void apiSend<OrderFlowQueued>(session, "POST", "/data/order-flow", body)
      .then((answer) => {
        updateJobs((page) => apply(page, answer.job, status));
        setError(null);
        setNotice(
          answer.existing
            ? `Задача потоку ордерів уже була активна — нову не створено. Її параметри: ${paramsText(answer.job.params)}.`
            : `Потік ордерів у черзі: ${paramsText(answer.job.params)}.`,
        );
        setEstimateTick((tick) => tick + 1);
      })
      .catch(fail)
      .finally(() => setRunning(null));
  };

  const busy = running !== null;
  const rows = jobs.data?.items ?? [];

  return (
    <section className="stack">
      <h2>Задачі</h2>
      <p className="muted">
        Довгі роботи воркера: докачування даних, пошук Optuna, перевірки. Закриття сторінки задачі не зупиняє.
      </p>

      <ProcessesBlock processes={processes} />

      <Running title={running} />
      <ErrorBanner error={error} onDismiss={() => setError(null)} />
      {notice !== null ? (
        <div className="banner banner--ok banner--row" role="status">
          <span>{notice}</span>
          <button type="button" onClick={() => setNotice(null)}>
            Сховати
          </button>
        </div>
      ) : null}

      <div className="row-controls">
        <label>
          <span className="label-line">
            Стан <FieldHelp id="column.job.status" />
          </span>
          <select value={status} onChange={(event) => setStatus(event.target.value)}>
            <option value="">Усі</option>
            {JOB_STATUSES.map((code) => (
              <option key={code} value={code}>
                {wordFor(jobStatusHelp(code), code)}
              </option>
            ))}
          </select>
        </label>
      </div>
      <SourceState data={jobs.data} error={jobs.error} />
      {jobs.data !== null && jobs.data.next_cursor !== null ? (
        <p className="banner banner--warn" role="status">
          Список неповний: тут {PAGE_LIMIT} найновіших задач, старіші не показано.
        </p>
      ) : null}
      {jobs.data !== null && rows.length === 0 ? (
        <Empty title={status === "" ? "Задач ще не було" : "Задач у цьому стані немає"}>
          Поставте докачування нижче — тут з'явиться його прогрес. Перевірку drift воркер ставить сам щодоби.
        </Empty>
      ) : null}
      <div className="table-wrap" hidden={rows.length === 0}>
        <table>
          <thead>
            <tr>
              <th>
                Задача <FieldHelp id="column.job.kind" />
              </th>
              <th>
                Стан <FieldHelp id="column.job.status" />
              </th>
              <th>
                Прогрес <FieldHelp id="column.job.progress" />
              </th>
              <th>
                Час <FieldHelp id="column.job.time" />
              </th>
              <th>
                Підсумок <FieldHelp id="column.job.result" />
              </th>
              <th>
                Дії <FieldHelp id="column.job.actions" />
              </th>
            </tr>
          </thead>
          <tbody>
            {rows.map((job) => (
              <tr key={job.id}>
                <td>
                  <Word id={jobHelp("job.kind", job.kind)} code={job.kind} />
                  <div className="muted">{paramsText(job.params)}</div>
                  {job.writes_journal ? <div className="muted">пише спроби в журнал</div> : null}
                </td>
                <td>
                  <Word id={jobStatusHelp(job.status)} code={job.status} />
                  {job.error !== null && job.error !== "CANCELED" ? (
                    <div>
                      <Word id={jobHelp("job.error", job.error)} code={job.error} />
                    </div>
                  ) : null}
                  {job.attempt > 1 ? <div className="muted">спроба {job.attempt}</div> : null}
                </td>
                <td>
                  {formatPercent(job.progress)}
                  <ProgressBar fraction={job.progress} />
                  {job.progress_message !== null ? <div className="muted">{job.progress_message}</div> : null}
                  {job.status === "RUNNING" && job.kind === ORDER_FLOW_KIND ? (
                    <OrderFlowRemaining session={session} job={job} onUnauthorized={onUnauthorized} />
                  ) : null}
                  {job.status === "QUEUED" ? <div className="muted">чекає, доки звільниться воркер</div> : null}
                </td>
                <td>
                  <div>
                    поставлено <Time ms={job.created_at_ms} />
                  </div>
                  {job.started_at_ms !== null ? (
                    <div>
                      почато <Time ms={job.started_at_ms} />
                    </div>
                  ) : null}
                  {job.finished_at_ms !== null ? (
                    <div>
                      кінець <Time ms={job.finished_at_ms} />
                    </div>
                  ) : null}
                </td>
                <td>
                  <JobResult result={job.result} />
                </td>
                <td>
                  <JobActions
                    job={job}
                    busy={busy}
                    canCancel={allowed("cancel_job")}
                    canRestart={allowed("restart_job")}
                    onCommand={command}
                    onOpenStudio={() => openScreen("studio")}
                  />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <EnqueueBlock
        session={session}
        onUnauthorized={onUnauthorized}
        processes={processes}
        busy={busy}
        canEnqueue={allowed("enqueue_job")}
        estimateTick={estimateTick}
        onBackfill={enqueueBackfill}
        onOrderFlow={enqueueOrderFlow}
      />
    </section>
  );
}

function JobActions({
  job,
  busy,
  canCancel,
  canRestart,
  onCommand,
  onOpenStudio,
}: {
  job: Job;
  busy: boolean;
  canCancel: boolean;
  canRestart: boolean;
  onCommand: (job: Job, action: "cancel" | "restart") => void;
  onOpenStudio: () => void;
}) {
  // Optuna is run, cancelled and resumed only from ML Studio, where the trial count is shown. Another journal-writing
  // kind (one this backend does not know) has no screen of its own: it keeps the backend's actions (cancel only, the
  // backend never offers a restart to it), so nobody needs an UPDATE in the database (M3).
  if (job.writes_journal && job.kind === OPTUNA_KIND) {
    return (
      <>
        <div className="muted">лише перегляд</div>
        <button type="button" onClick={onOpenStudio}>
          Відкрити в ML Studio
        </button>
      </>
    );
  }
  if (job.actions.length === 0) return <>—</>;
  return (
    <div className="row-controls">
      {job.actions.includes("cancel") ? (
        <span>
          <button type="button" disabled={busy || !canCancel} onClick={() => onCommand(job, "cancel")}>
            Скасувати
          </button>{" "}
          <FieldHelp id="action.cancel_job" />
        </span>
      ) : null}
      {job.actions.includes("restart") ? (
        <span>
          <button type="button" disabled={busy || !canRestart} onClick={() => onCommand(job, "restart")}>
            Перезапустити
          </button>{" "}
          <FieldHelp id="action.restart_job" />
        </span>
      ) : null}
    </div>
  );
}

function ProgressBar({ fraction }: { fraction: string }) {
  const value = Number(fraction);
  if (!Number.isFinite(value)) return null;
  return <progress className="job-progress" max={1} value={Math.min(Math.max(value, 0), 1)} />;
}

// `jobs.result` as the worker wrote it; the screen does not interpret it.
function JobResult({ result }: { result: Job["result"] }) {
  if (result === null) return <>—</>;
  const keys = Object.keys(result);
  if (keys.length === 0) return <span className="muted">порожньо</span>;
  return (
    <details>
      <summary>{keys.slice(0, 3).join(", ") + (keys.length > 3 ? "…" : "")}</summary>
      <pre className="scroll-box">{JSON.stringify(result, null, 2)}</pre>
    </details>
  );
}

// The time left of a running order-flow job: the backend's price for the days of its range not loaded yet.
function OrderFlowRemaining({ session, job, onUnauthorized }: { session: Session; job: Job; onUnauthorized: () => void }) {
  const query = estimateQuery(paramSymbols(job.params), paramMs(job.params, "start_ms"), paramMs(job.params, "end_ms"));
  const estimate = usePolled(
    useCallback(() => apiGet<Estimate>(session, `/data/order-flow/estimate?${query}`), [session, query]),
    onUnauthorized,
    "Не вдалося оцінити час",
    { intervalMs: ESTIMATE_POLL_MS },
  );
  if (estimate.error !== null) return <div className="muted">оцінку часу не вдалося отримати</div>;
  if (estimate.data === null) return null;
  return (
    <div className="muted">
      лишилось діб: {estimate.data.days_to_load}
      {estimate.data.estimated_ms === null ? " · час невідомий" : ` · ще ≈ ${formatSpan(estimate.data.estimated_ms)}`}{" "}
      <FieldHelp id="metric.order_flow.estimated" />
    </div>
  );
}

const ROLE_WORDS: Record<Process["role"], string> = {
  backend: "Торговий процес",
  worker: "Воркер",
  collector: "Колектор",
};

function ProcessesBlock({ processes }: { processes: Polled<Processes> }) {
  const data = processes.data;
  const worker = data?.processes.find((item) => item.role === "worker");
  const collector = data?.processes.find((item) => item.role === "collector");
  return (
    <>
      <SourceState data={data} error={processes.error} />
      {data !== null ? (
        <div className="row-controls">
          {data.processes.map((item) => (
            <ProcessChip key={item.role} process={item} stale={processes.error !== null} />
          ))}
        </div>
      ) : null}
      {processes.error === null && worker?.state === "NOT_RUNNING" ? (
        <div className="banner banner--error" role="alert">
          <strong>Задачі стоять: воркер не запущено.</strong> Поставлені задачі чекатимуть у черзі, зокрема перевірка
          drift. Запустіть його в терміналі: <code>{WORKER_COMMAND}</code> (або автозапуск — getting-started, крок 5А).
        </div>
      ) : null}
      {processes.error === null && collector?.state === "NOT_RUNNING" ? (
        <div className="banner banner--warn" role="status">
          Колектор не працює: ліквідації й хвіст деривативів не збираються. Запуск: <code>{COLLECTOR_COMMAND}</code>
        </div>
      ) : null}
      {data !== null && processes.error === null && data.queued_unknown_kinds !== null && data.queued_unknown_kinds.length > 0 ? (
        <div className="banner banner--warn" role="status">
          У черзі є задачі, яких воркер не знає:{" "}
          {data.queued_unknown_kinds.map((kind) => wordFor(jobHelp("job.kind", kind), kind)).join(", ")}. Воркер їх не
          візьме, доки його не оновлять і не перезапустять (після <code>git pull</code>).
        </div>
      ) : null}
    </>
  );
}

// After a failed refresh the last answer stays visible but grey and marked: an old "works" is not a fact (M5).
function ProcessChip({ process, stale }: { process: Process; stale: boolean }) {
  const tone = stale
    ? "chip--stale"
    : process.state === "RUNNING"
      ? "chip--ok"
      : process.state === "NOT_RUNNING"
        ? "chip--bad"
        : "chip--warn";
  return (
    <span className={`chip ${tone}`}>
      {stale ? "не вдалося перевірити · раніше " : null}
      {ROLE_WORDS[process.role]}: <Word id={jobHelp("process", process.state)} code={process.state} hint={false} />
      {process.code_commit !== null ? (
        <span title={process.code_commit}>
          {" "}
          · версія {process.code_commit.slice(0, 8)}
          {process.code_dirty === true ? " + незакомічені зміни" : ""}
        </span>
      ) : null}
      {process.reason !== null ? (
        <>
          {" "}
          · <Word id={jobHelp("process.reason", process.reason)} code={process.reason} />
        </>
      ) : (
        <>
          {" "}
          <FieldHelp id={`status.process.${process.state}`} />
        </>
      )}
      {process.since_ms !== null ? (
        <span className="muted">
          {" "}
          · з <Time ms={process.since_ms} />
        </span>
      ) : null}
    </span>
  );
}

// Whether the worker is known to take these kinds. Anything short of "RUNNING and lists them" is a warning (M5):
// the job would then wait in the queue. The answer does not lock the button: the job is kept and taken later.
function kindWarning(processes: Polled<Processes>, kinds: readonly string[]): string | null {
  const unverified = "Не вдалося перевірити, чи воркер візьме таку задачу: вона може чекати в черзі.";
  if (processes.data === null || processes.error !== null) return unverified;
  const worker = processes.data.processes.find((item) => item.role === "worker");
  if (worker === undefined) return unverified;
  if (worker.state === "NOT_RUNNING") return "Воркер не запущено: задача чекатиме в черзі, доки його не запустять.";
  if (worker.state !== "RUNNING" || worker.job_kinds === null) return unverified;
  const known = worker.job_kinds;
  const missing = kinds.filter((kind) => !known.includes(kind));
  if (missing.length === 0) return null;
  const words = missing.map((kind) => wordFor(jobHelp("job.kind", kind), kind)).join(", ");
  return `Воркер не знає виду «${words}» (він на старішому коді): задача чекатиме в черзі, доки воркер не оновлять і не перезапустять.`;
}

function EnqueueBlock({
  session,
  onUnauthorized,
  processes,
  busy,
  canEnqueue,
  estimateTick,
  onBackfill,
  onOrderFlow,
}: {
  session: Session;
  onUnauthorized: () => void;
  processes: Polled<Processes>;
  busy: boolean;
  canEnqueue: boolean;
  estimateTick: number;
  onBackfill: () => void;
  onOrderFlow: (body: Schemas["OrderFlowIn"]) => void;
}) {
  const [what, setWhat] = useState<"market" | "order_flow">("market");
  return (
    <div className="card stack">
      <h3>Поставити задачу</h3>
      <label>
        <span className="label-line">
          Що докачати <FieldHelp id="column.job.enqueue_kind" />
        </span>
        <select value={what} onChange={(event) => setWhat(event.target.value === "order_flow" ? "order_flow" : "market")}>
          <option value="market">Свічки, funding, деривативи</option>
          <option value="order_flow">Потік ордерів</option>
        </select>
      </label>
      {what === "market" ? (
        <MarketForm processes={processes} busy={busy} canEnqueue={canEnqueue} onBackfill={onBackfill} />
      ) : (
        <OrderFlowForm
          session={session}
          onUnauthorized={onUnauthorized}
          processes={processes}
          busy={busy}
          canEnqueue={canEnqueue}
          estimateTick={estimateTick}
          onOrderFlow={onOrderFlow}
        />
      )}
    </div>
  );
}

function MarketForm({
  processes,
  busy,
  canEnqueue,
  onBackfill,
}: {
  processes: Polled<Processes>;
  busy: boolean;
  canEnqueue: boolean;
  onBackfill: () => void;
}) {
  const warning = kindWarning(processes, BACKFILL_KINDS);
  return (
    <>
      <p className="muted">
        Свічки 1h і funding для символів налаштувань, деривативи — для символів досліджень, від BACKFILL_START_MS.
        Докачується лише відсутнє, тож повтор безпечний і зазвичай короткий.
      </p>
      {warning !== null ? (
        <p className="banner banner--warn" role="status">
          {warning}
        </p>
      ) : null}
      <div className="row-controls">
        <button type="button" disabled={busy || !canEnqueue} onClick={onBackfill}>
          Поставити докачування
        </button>
        <FieldHelp id="action.enqueue_backfill" />
      </div>
    </>
  );
}

function OrderFlowForm({
  session,
  onUnauthorized,
  processes,
  busy,
  canEnqueue,
  estimateTick,
  onOrderFlow,
}: {
  session: Session;
  onUnauthorized: () => void;
  processes: Polled<Processes>;
  busy: boolean;
  canEnqueue: boolean;
  estimateTick: number;
  onOrderFlow: (body: Schemas["OrderFlowIn"]) => void;
}) {
  const [symbol, setSymbol] = useState("");
  const [fromDay, setFromDay] = useState("");
  const [lastDay, setLastDay] = useState("");
  // A half-typed date reads as "" (= the default bound): until it is whole, nothing is priced or sent.
  const [fromBad, setFromBad] = useState(false);
  const [lastBad, setLastBad] = useState(false);

  // The symbols of the settings: the default price (no parameters) lists them.
  const defaults = usePolled(
    useCallback(() => apiGet<Estimate>(session, "/data/order-flow/estimate"), [session]),
    onUnauthorized,
    "Не вдалося прочитати символи потоку ордерів",
    { intervalMs: null },
  );

  const startMs = utcDayStartMs(fromDay);
  const lastMs = utcDayStartMs(lastDay);
  // The form asks for the last day inclusive; the API takes the end exclusive.
  const endMs = lastMs === null ? null : lastMs + DAY_MS;
  const symbols = symbol === "" ? null : [symbol];
  const query = estimateQuery(symbols, startMs, endMs);
  const estimate = usePolled(
    useCallback(() => apiGet<Estimate>(session, `/data/order-flow/estimate?${query}`), [session, query]),
    onUnauthorized,
    "Не вдалося порахувати ціну",
    { intervalMs: ESTIMATE_POLL_MS, tick: estimateTick },
  );
  const price = estimate.data;
  const warning = kindWarning(processes, ORDER_FLOW_KINDS);
  // Fail-closed: no price for exactly these parameters — no enqueue.
  const typing = fromBad || lastBad;
  const priced = price !== null && estimate.error === null && !typing;

  return (
    <>
      <div className="row-controls">
        <label>
          <span className="label-line">
            Пара <FieldHelp id="column.order_flow.symbol" />
          </span>
          <select value={symbol} onChange={(event) => setSymbol(event.target.value)}>
            <option value="">Усі символи досліджень</option>
            {(defaults.data?.symbols ?? []).map((item) => (
              <option key={item.symbol} value={item.symbol}>
                {item.symbol}
              </option>
            ))}
          </select>
        </label>
        <label>
          <span className="label-line">
            Перша доба (UTC) <FieldHelp id="column.order_flow.first_day" />
          </span>
          <input
            type="date"
            value={fromDay}
            onChange={(event) => {
              setFromDay(event.target.value);
              setFromBad(event.target.validity.badInput);
            }}
          />
        </label>
        <label>
          <span className="label-line">
            Остання доба (UTC, включно) <FieldHelp id="column.order_flow.last_day" />
          </span>
          <input
            type="date"
            value={lastDay}
            onChange={(event) => {
              setLastDay(event.target.value);
              setLastBad(event.target.validity.badInput);
            }}
          />
        </label>
      </div>
      <p className="muted">
        Порожня перша доба — від ORDER_FLOW_START_MS, порожня остання — до вчора. Межі перевіряє бекенд.
      </p>
      {defaults.error !== null ? <p className="muted">Список символів не прочитано: доступний лише варіант «усі».</p> : null}

      <SourceState data={price} error={estimate.error} />
      {price !== null ? (
        <div className="card">
          <strong>Ціна</strong>
          <div>
            Доби {formatUtcDay(price.start_ms)} — {formatUtcDay(price.end_ms - DAY_MS)} (UTC). Бракує діб:{" "}
            <strong>{price.days_to_load}</strong> <FieldHelp id="metric.order_flow.days_to_load" />
          </div>
          <div>
            Орієнтовний час:{" "}
            {price.estimated_ms === null ? (
              "невідомий — ще не було завершеної задачі потоку ордерів"
            ) : (
              <strong>≈ {formatSpan(price.estimated_ms)}</strong>
            )}{" "}
            <FieldHelp id="metric.order_flow.estimated" />
          </div>
          {price.symbols.length > 1 ? (
            <ul>
              {price.symbols.map((item) => (
                <li key={item.symbol}>
                  {item.symbol}: бракує {item.days_to_load}, уже є {item.days_complete}{" "}
                  <FieldHelp id="metric.order_flow.symbol_days" />
                </li>
              ))}
            </ul>
          ) : null}
          {price.days_to_load === 0 ? <div className="muted">Усі доби вже є: задача пройде без мережі.</div> : null}
          <div className="muted">
            Воркер бере задачі по одній, без витіснення: поки довга задача потоку ордерів виконується, решта, зокрема
            щоденна перевірка drift, чекає.
          </div>
        </div>
      ) : null}
      {price?.active_job != null ? (
        <p className="banner banner--warn" role="status">
          Задача потоку ордерів уже активна (
          <Word id={jobStatusHelp(price.active_job.status)} code={price.active_job.status} hint={false} />;{" "}
          {paramsText(price.active_job.params)}). «Поставити» поверне її, а не створить нову.
        </p>
      ) : null}
      {price?.running_job != null && price.running_job.id !== price.active_job?.id ? (
        <p className="banner" role="status">
          Воркер зараз виконує «{wordFor(jobHelp("job.kind", price.running_job.kind), price.running_job.kind)}»
          {price.running_job.started_at_ms !== null ? (
            <>
              {" "}
              з <Time ms={price.running_job.started_at_ms} />
            </>
          ) : null}
          : нова задача почнеться після неї.
        </p>
      ) : null}
      {warning !== null ? (
        <p className="banner banner--warn" role="status">
          {warning}
        </p>
      ) : null}
      <div className="row-controls">
        <button
          type="button"
          disabled={busy || !canEnqueue || !priced}
          onClick={() => onOrderFlow({ symbols, start_ms: startMs, end_ms: endMs })}
        >
          Поставити потік ордерів
        </button>
        <FieldHelp id="action.enqueue_order_flow" />
        {typing ? <span className="muted">дату набрано не до кінця</span> : null}
        {!priced && !typing ? <span className="muted">кнопка стане активною, коли ціну буде пораховано</span> : null}
      </div>
    </>
  );
}

function jobsPath(status: string): string {
  const params = new URLSearchParams({ limit: String(PAGE_LIMIT) });
  if (status !== "") params.set("status", status);
  return `/jobs?${params.toString()}`;
}

function estimateQuery(symbols: readonly string[] | null, startMs: number | null, endMs: number | null): string {
  const params = new URLSearchParams();
  if (symbols !== null && symbols.length > 0) params.set("symbols", symbols.join(","));
  if (startMs !== null) params.set("start_ms", String(startMs));
  if (endMs !== null) params.set("end_ms", String(endMs));
  return params.toString();
}

function paramSymbols(params: Job["params"]): string[] | null {
  const value = params.symbols;
  if (!Array.isArray(value)) return null;
  const symbols = value.filter((item): item is string => typeof item === "string");
  return symbols.length === value.length ? symbols : null;
}

function paramMs(params: Job["params"], key: string): number | null {
  const value = params[key];
  return typeof value === "number" && Number.isInteger(value) ? value : null;
}

// Symbols and the day range of a job, as they stand in `params` (only the keys this screen knows how to read).
function paramsText(params: Job["params"]): string {
  const parts: string[] = [];
  const symbols = paramSymbols(params);
  if (symbols !== null) parts.push(symbols.join(", "));
  const start = paramMs(params, "start_ms");
  const end = paramMs(params, "end_ms");
  if (start !== null && "end_ms" in params) {
    parts.push(`${formatUtcDay(start)} — ${end === null ? "вчора" : formatUtcDay(end - DAY_MS)} (UTC)`);
  } else if (start !== null) {
    parts.push(`від ${formatUtcDay(start)} (UTC)`);
  }
  const day = paramMs(params, "day_ms");
  if (day !== null) parts.push(`доба ${formatUtcDay(day)} (UTC)`);
  return parts.length === 0 ? "" : parts.join(" · ");
}

function isJob(data: unknown): data is Job {
  return (
    typeof data === "object" &&
    data !== null &&
    "id" in data &&
    typeof data.id === "string" &&
    "kind" in data &&
    typeof data.kind === "string" &&
    "status" in data &&
    typeof data.status === "string" &&
    "created_at_ms" in data &&
    typeof data.created_at_ms === "number" &&
    "actions" in data &&
    Array.isArray(data.actions) &&
    "writes_journal" in data &&
    typeof data.writes_journal === "boolean"
  );
}

// One changed job from the socket or a command answer. A job outside the filter leaves the list; an old job outside
// the shown page does not appear among the newest.
function apply(page: Page, incoming: Job, status: string): Page {
  const known = page.items.some((row) => row.id === incoming.id);
  const rest = page.items.filter((row) => row.id !== incoming.id);
  if (status !== "" && incoming.status !== status) return { ...page, items: rest };
  if (known) return { ...page, items: page.items.map((row) => (row.id === incoming.id ? incoming : row)) };
  const oldest = rest[rest.length - 1];
  if (page.next_cursor !== null && oldest !== undefined && incoming.created_at_ms < oldest.created_at_ms) return page;
  const items = [...rest, incoming].sort((left, right) => right.created_at_ms - left.created_at_ms);
  return { ...page, items };
}
