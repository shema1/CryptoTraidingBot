import { useEffect, useId, useRef, useState, type KeyboardEvent as ReactKeyboardEvent } from "react";

import { ApiCallError, apiGet, apiList, apiSend, type Schemas, type Session } from "../api/client";
import { openUiSocket } from "../api/socket";
import { ConfirmDialog } from "../confirm/ConfirmDialog";
import { useConfirmedCommands } from "../confirm/command";
import { formatText, formatUtc } from "../format";
import { FieldHelp } from "../help/FieldHelp";
import { jobStatusHelp, modelStatusHelp, trialStateHelp } from "../labels";

type Spec = Schemas["OptunaSpec"];
type Job = Schemas["JobOut"];
type Journal = Schemas["JournalOut"];
type Experiment = Schemas["ExperimentOut"];
type Trial = Schemas["TrialOut"];
type Fold = Schemas["FoldOut"];
type Model = Schemas["ModelOut"];
type Card = Schemas["ModelCard"];
type Slippage = Schemas["SlippageReport"];
type InvalidateBody = Schemas["TrialInvalidateIn"];
type Invalidated = Schemas["TrialInvalidated"];

type Props = {
  session: Session;
  onUnauthorized: () => void;
};

type FormState = {
  strategy: "ema_cross" | "breakout";
  n_trials: string;
  seed: string;
  initial_equity: string;
  maintenance_margin_rate: string;
  min_equity_usd: string;
  max_notional_per_symbol_usd: string;
};

export function Studio({ session, onUnauthorized }: Props) {
  const [spec, setSpec] = useState<Spec | null>(null);
  const [form, setForm] = useState<FormState | null>(null);
  const [jobs, setJobs] = useState<Job[]>([]);
  const [journal, setJournal] = useState<Journal | null>(null);
  const [experiments, setExperiments] = useState<Experiment[]>([]);
  const [experimentId, setExperimentId] = useState<string | null>(null);
  const [trials, setTrials] = useState<Trial[]>([]);
  const [trialId, setTrialId] = useState<number | null>(null);
  const [models, setModels] = useState<Model[]>([]);
  const [modelVersion, setModelVersion] = useState<string | null>(null);
  const [card, setCard] = useState<Card | null>(null);
  const [slippage, setSlippage] = useState<Slippage | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [approveOpen, setApproveOpen] = useState(false);
  const [reason, setReason] = useState("");
  const [notice, setNotice] = useState<string | null>(null);
  const commands = useConfirmedCommands(session, onUnauthorized, (text) => {
    setNotice(null);
    setError(text);
  });

  useEffect(() => {
    let stop = false;
    const fail = (caught: unknown) => {
      if (stop) return;
      if (caught instanceof ApiCallError && caught.status === 401) {
        onUnauthorized();
        return;
      }
      setError(caught instanceof ApiCallError ? caught.message : "Не вдалося оновити ML Studio");
    };
    const load = () => {
      void apiGet<Spec>(session, "/jobs/optuna/spec")
        .then((body) => {
          if (stop) return;
          setSpec(body);
          setForm((current) => current ?? formFrom(body));
        })
        .catch(fail);
      void apiList<Job>(session, "/jobs?kind=optuna_meta")
        .then((rows) => {
          if (!stop) setJobs(rows);
        })
        .catch(fail);
      void apiGet<Journal>(session, "/models/journal")
        .then((body) => {
          if (!stop) setJournal(body);
        })
        .catch(fail);
      void apiList<Experiment>(session, "/models/experiments")
        .then((rows) => {
          if (!stop) setExperiments(rows);
        })
        .catch(fail);
      void apiList<Model>(session, "/models")
        .then((rows) => {
          if (!stop) {
            setModels(rows);
            setError(null);
          }
        })
        .catch(fail);
    };
    load();
    const timer = window.setInterval(load, 5000);
    const close = openUiSocket(
      session,
      ["jobs"],
      (channel, data) => {
        if (channel !== "jobs" || !isJob(data) || data.kind !== "optuna_meta") return;
        setJobs((rows) => mergeJob(rows, data));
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

  useEffect(() => {
    if (experimentId === null) {
      setTrials([]);
      setTrialId(null);
      return;
    }
    let stop = false;
    void apiList<Trial>(session, `/models/experiments/${encodeURIComponent(experimentId)}/trials`)
      .then((rows) => {
        if (stop) return;
        setTrials(rows);
        setTrialId(rows[0]?.id ?? null);
      })
      .catch((caught: unknown) => {
        if (stop) return;
        if (caught instanceof ApiCallError && caught.status === 401) onUnauthorized();
        else setError(caught instanceof ApiCallError ? caught.message : "Не вдалося прочитати спроби");
      });
    return () => {
      stop = true;
    };
  }, [session, experimentId, onUnauthorized]);

  useEffect(() => {
    if (modelVersion === null) {
      setCard(null);
      setSlippage(null);
      return;
    }
    let stop = false;
    const version = encodeURIComponent(modelVersion);
    void apiGet<Card>(session, `/models/${version}`)
      .then((body) => {
        if (!stop) setCard(body);
      })
      .catch((caught: unknown) => {
        if (!stop) setError(caught instanceof ApiCallError ? caught.message : "Не вдалося прочитати модель");
      });
    void apiGet<Slippage>(session, `/models/${version}/slippage`)
      .then((body) => {
        if (!stop) setSlippage(body);
      })
      .catch((caught: unknown) => {
        if (stop) return;
        setSlippage(null);
        if (caught instanceof ApiCallError && caught.status !== 404 && caught.status !== 409) {
          setError(caught.message);
        }
      });
    return () => {
      stop = true;
    };
  }, [session, modelVersion]);

  const fail = (caught: unknown) => {
    if (caught instanceof ApiCallError && caught.status === 401) {
      onUnauthorized();
      return;
    }
    setError(caught instanceof ApiCallError ? caught.message : "Команда не виконалась");
  };

  const enqueue = () => {
    if (form === null) return;
    const nTrials = Number(form.n_trials);
    const seed = Number(form.seed);
    if (!Number.isInteger(nTrials) || !Number.isInteger(seed)) {
      setError("Кількість спроб і seed мають бути цілими числами");
      return;
    }
    setBusy(true);
    void apiSend<Job>(session, "POST", "/jobs/optuna", {
      strategy: form.strategy,
      n_trials: nTrials,
      seed,
      initial_equity: form.initial_equity,
      maintenance_margin_rate: form.maintenance_margin_rate,
      min_equity_usd: form.min_equity_usd,
      max_notional_per_symbol_usd: form.max_notional_per_symbol_usd,
    })
      .then((job) => {
        setJobs((rows) => mergeJob(rows, job));
        setError(null);
      })
      .catch(fail)
      .finally(() => setBusy(false));
  };

  const command = (jobId: string, action: "cancel" | "resume") => {
    setBusy(true);
    void apiSend<Job>(session, "POST", `/jobs/${jobId}/${action}`)
      .then((job) => {
        setJobs((rows) => mergeJob(rows, job));
        setError(null);
      })
      .catch(fail)
      .finally(() => setBusy(false));
  };

  const selectedTrial = trials.find((trial) => trial.id === trialId) ?? null;

  // POST /models/trials/{id}/invalidate: the first request carries only the reason. The backend answers
  // CONFIRMATION_REQUIRED with INVALIDATE TRIAL <id> <reason> (reason normalized by the backend).
  const invalidate = (trial: Trial) => {
    if (reason.trim() === "") {
      setNotice(null);
      setError("Вкажіть причину: витік даних чи помилка конвеєра");
      return;
    }
    const body: InvalidateBody = { reason };
    commands.send<Invalidated>({
      method: "POST",
      path: `/models/trials/${encodeURIComponent(String(trial.id))}/invalidate`,
      body,
      title: `Позначити спробу ${trial.trial_no} недійсною`,
      helpId: "action.invalidate_trial",
      facts: [
        `Експеримент: ${experimentId ?? "—"}`,
        `Спроба №${trial.trial_no} (id ${trial.id}) · ${trial.state}`,
        `Причина: ${reason}`,
      ],
      done: (result) => {
        setTrials((rows) => rows.map((row) => (row.id === result.trial_id ? { ...row, invalidated: true } : row)));
        setReason("");
        setNotice(`Спробу id ${result.trial_id} позначено недійсною: ${result.reason}`);
        setError(null);
      },
    });
  };

  return (
    <div className="stack">
      {error !== null ? <p className="banner banner--error">{error}</p> : null}
      {notice !== null ? (
        <p className="banner banner--ok" role="status">
          {notice}
        </p>
      ) : null}
      <p className="muted">
        Пошук записує спроби в журнал і не відкриває hold-out. Статус CANDIDATE з'являється після допуску й
        перенавчання. Тут його можна переглянути і затвердити.
      </p>
      <section className="cards">
        <article className="card">
          <h2>
            Спроби журналу <FieldHelp id="ml.trial_count" />
          </h2>
          <p>{journal === null ? "…" : journal.trial_count}</p>
        </article>
        <article className="card">
          <h2>
            Відкриття hold-out <FieldHelp id="ml.holdout_openings" />
          </h2>
          {journal === null || journal.openings.length === 0 ? <p className="muted">Ще не відкривали.</p> : null}
          <ul>
            {journal?.openings.map((item) => (
              <li key={`${item.holdout_from_ms}:${item.holdout_to_ms}`}>
                {item.openings} із {item.limit} · {formatUtc(item.holdout_from_ms)} — {formatUtc(item.holdout_to_ms)}
              </li>
            ))}
          </ul>
        </article>
      </section>

      <section>
        <h2>Пошук Optuna</h2>
        {spec === null || form === null ? <p className="muted">Параметри ще не завантажені.</p> : null}
        {spec !== null && form !== null ? (
          <>
            <p>
              Символи: {spec.symbols.join(", ")}. Торговий: {spec.trading_symbol}.
            </p>
            <p>
              Таргет <FieldHelp id="ml.tp_atr_mult" /> {show(spec.target.tp_atr_mult)} ·{" "}
              <FieldHelp id="ml.sl_atr_mult" /> {show(spec.target.sl_atr_mult)} · <FieldHelp id="ml.horizon_bars" />{" "}
              {show(spec.target.horizon_bars)}
            </p>
            <p>
              Діапазони <FieldHelp id="ml.optuna_ranges" /> {show(spec.ranges.num_leaves)} листя, глибина{" "}
              {show(spec.ranges.max_depth)}, спроб {spec.n_trials_min}–{spec.n_trials_max}.
            </p>
            <p>
              Поріг вигоди <FieldHelp id="ml.min_edge" /> {spec.min_edge_atr}. Поріг імовірності{" "}
              <FieldHelp id="ml.min_confidence" /> {spec.min_confidence}. Пошук їх не змінює.
            </p>
            <div className="row-controls">
              <label>
                <span className="label-line">
                  Правило <FieldHelp id="ml.primary_strategy" />
                </span>
                <select
                  value={form.strategy}
                  onChange={(event) => setForm({ ...form, strategy: event.target.value === "breakout" ? "breakout" : "ema_cross" })}
                >
                  {spec.strategies.map((item) => (
                    <option key={item.name} value={item.name}>
                      {item.name}
                    </option>
                  ))}
                </select>
              </label>
              <label>
                Кількість спроб
                <input value={form.n_trials} onChange={(event) => setForm({ ...form, n_trials: event.target.value })} />
              </label>
              <label>
                Seed
                <input value={form.seed} onChange={(event) => setForm({ ...form, seed: event.target.value })} />
              </label>
              <label>
                Капітал бектесту
                <input
                  value={form.initial_equity}
                  onChange={(event) => setForm({ ...form, initial_equity: event.target.value })}
                />
              </label>
              <label>
                Маржа
                <input
                  value={form.maintenance_margin_rate}
                  onChange={(event) => setForm({ ...form, maintenance_margin_rate: event.target.value })}
                />
              </label>
              <label>
                Мінімальний капітал
                <input
                  value={form.min_equity_usd}
                  onChange={(event) => setForm({ ...form, min_equity_usd: event.target.value })}
                />
              </label>
              <label>
                Стеля номіналу
                <input
                  value={form.max_notional_per_symbol_usd}
                  onChange={(event) => setForm({ ...form, max_notional_per_symbol_usd: event.target.value })}
                />
              </label>
              <button type="button" disabled={busy} onClick={enqueue}>
                Поставити пошук
              </button>
            </div>
          </>
        ) : null}
      </section>

      <section>
        <h2>Задачі пошуку</h2>
        {jobs.length === 0 ? <p className="muted">Задач Optuna немає.</p> : null}
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>
                  Статус <FieldHelp id="column.job.status" />
                </th>
                <th>
                  Прогрес <FieldHelp id="column.job.progress" />
                </th>
                <th>Спроба</th>
                <th>Поставлено</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {jobs.map((job) => (
                <tr key={job.id}>
                  <td>
                    {job.status} <StatusHelp id={jobStatusHelp(job.status)} />
                    {job.error !== null ? <span className="muted"> {job.error}</span> : null}
                  </td>
                  <td>
                    {job.progress}
                    {job.progress_message !== null ? <span className="muted"> {job.progress_message}</span> : null}
                  </td>
                  <td>{job.attempt}</td>
                  <td>{formatUtc(job.created_at_ms)}</td>
                  <td>
                    {job.status === "QUEUED" || job.status === "RUNNING" ? (
                      <button type="button" disabled={busy} onClick={() => command(job.id, "cancel")}>
                        Скасувати
                      </button>
                    ) : null}
                    {job.status === "FAILED" || job.status === "CANCELED" ? (
                      <button type="button" disabled={busy} onClick={() => command(job.id, "resume")}>
                        Продовжити
                      </button>
                    ) : null}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      <section>
        <h2>Журнал</h2>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>
                  Експеримент <FieldHelp id="column.ml.experiment" />
                </th>
                <th>Лінія</th>
                <th>Спроби</th>
                <th>
                  DSR <FieldHelp id="metric.dsr" />
                </th>
                <th>
                  PBO <FieldHelp id="metric.pbo" />
                </th>
              </tr>
            </thead>
            <tbody>
              {experiments.map((row) => (
                <tr key={row.id}>
                  <td>
                    <button type="button" onClick={() => setExperimentId(row.id)}>
                      {row.id}
                    </button>
                  </td>
                  <td>
                    {row.research_line} <span className="muted">{row.label_type}</span>
                  </td>
                  <td>{row.trial_count}</td>
                  <td>{formatText(row.dsr)}</td>
                  <td>{formatText(row.pbo)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        {selectedTrial === null ? <p className="muted">Оберіть експеримент, щоб побачити фолди.</p> : null}
        {trials.length > 0 ? (
          <label>
            <span className="label-line">
              Спроба <FieldHelp id="column.ml.trial" />
            </span>
            <select
              value={trialId ?? ""}
              onChange={(event) => setTrialId(Number(event.target.value))}
            >
              {trials.map((trial) => (
                <option key={trial.id} value={trial.id}>
                  {trial.trial_no} · {trial.state}
                  {trial.invalidated ? " · недійсна" : ""}
                </option>
              ))}
            </select>
          </label>
        ) : null}
        {selectedTrial !== null && !selectedTrial.invalidated ? (
          <div className="row-controls">
            <label>
              <span className="label-line">
                Причина <FieldHelp id="ml.invalidation_reason" />
              </span>
              <input value={reason} spellCheck={false} onChange={(event) => setReason(event.target.value)} />
            </label>
            <button
              type="button"
              className="button-danger"
              disabled={commands.locked || reason.trim() === ""}
              onClick={() => invalidate(selectedTrial)}
            >
              Позначити недійсною
            </button>
            <FieldHelp id="action.invalidate_trial" />
          </div>
        ) : null}
        {selectedTrial !== null && selectedTrial.invalidated ? (
          <p className="muted">
            Спробу позначено недійсною: вона лишається в N, але не входить у DSR і PBO.{" "}
            <FieldHelp id="action.invalidate_trial" />
          </p>
        ) : null}
        {selectedTrial !== null ? (
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>
                    Фолд <FieldHelp id="column.ml.fold" />
                  </th>
                  <th>
                    Усі символи <FieldHelp id="column.ml.all_symbols" />
                  </th>
                  <th>
                    Торговий <FieldHelp id="column.ml.trading" />
                  </th>
                  <th>
                    Без фільтра <FieldHelp id="column.ml.unfiltered" />
                  </th>
                  <th>
                    Оцінені <FieldHelp id="column.ml.scored" />
                  </th>
                </tr>
              </thead>
              <tbody>
                {selectedTrial.folds.map((fold) => (
                  <tr key={fold.fold_index}>
                    <td>
                      {fold.fold_index}
                      <div className="muted">{formatUtc(fold.test_start_ms)}</div>
                    </td>
                    <td>
                      <Metrics metrics={fold.all_symbols} />
                    </td>
                    <td>
                      <Metrics metrics={fold.trading} />
                    </td>
                    <td>
                      <Metrics metrics={fold.unfiltered} />
                    </td>
                    <td>
                      <Metrics metrics={fold.scored_unfiltered} />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : null}
        {selectedTrial !== null ? <StatusHelp id={trialStateHelp(selectedTrial.state)} /> : null}
      </section>

      <section>
        <h2>Моделі</h2>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Версія</th>
                <th>Статус</th>
                <th>Символ</th>
                <th>
                  DSR <FieldHelp id="metric.dsr" />
                </th>
                <th>
                  PBO <FieldHelp id="metric.pbo" />
                </th>
              </tr>
            </thead>
            <tbody>
              {models.map((row) => (
                <tr key={row.model_version}>
                  <td>
                    <button type="button" onClick={() => setModelVersion(row.model_version)}>
                      {row.model_version}
                    </button>
                  </td>
                  <td>
                    {row.status} <StatusHelp id={modelStatusHelp(row.status)} />
                  </td>
                  <td>{row.trade_symbol}</td>
                  <td>{show(row.metrics?.dsr)}</td>
                  <td>{show(row.metrics?.pbo)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        {card !== null ? (
          <article className="card">
            <h3>
              {card.model_version} <StatusHelp id={modelStatusHelp(card.status)} />
            </h3>
            <p>
              {card.status} · {card.label_type}
              {card.git_dirty ? " · код був незакомічений" : ""}
            </p>
            <p>
              Вигода {show(card.decision_rule?.min_edge_atr)} <FieldHelp id="ml.min_edge" /> · імовірність{" "}
              {show(card.decision_rule?.min_confidence)} <FieldHelp id="ml.min_confidence" />
            </p>
            <p>
              N до відкриття: {card.n_trials_total ?? "—"} · hold-out PF {show(card.metrics?.holdout_net_pf)}{" "}
              <FieldHelp id="metric.profit_factor" />
            </p>
            <h3>
              Коридор <FieldHelp id="ml.corridor" />
            </h3>
            {card.live_corridor === null ? <p className="muted">Коридору ще немає.</p> : <RecordView value={card.live_corridor} />}
            <h3>
              Прослизання <FieldHelp id="metric.slippage_report" />
            </h3>
            {slippage === null ? <p className="muted">Звіту немає.</p> : <SlippageView report={slippage} />}
            {card.status === "CANDIDATE" && card.label_type !== "direct" ? (
              <button type="button" onClick={() => setApproveOpen(true)}>
                Затвердити <FieldHelp id="action.approve_model" />
              </button>
            ) : null}
          </article>
        ) : null}
      </section>
      {approveOpen && card !== null ? (
        <ApproveDialog
          session={session}
          version={card.model_version}
          onClose={() => setApproveOpen(false)}
          onDone={(next) => {
            setCard(next);
            setModels((rows) => rows.map((row) => (row.model_version === next.model_version ? { ...row, status: next.status } : row)));
            setApproveOpen(false);
            setError(null);
          }}
          onError={fail}
        />
      ) : null}
      {commands.prompt !== null ? (
        <ConfirmDialog prompt={commands.prompt} onClose={commands.close} onUnauthorized={onUnauthorized} />
      ) : null}
    </div>
  );
}

function formFrom(spec: Spec): FormState {
  const strategy = spec.strategies.some((item) => item.name === "ema_cross") ? "ema_cross" : "breakout";
  return {
    strategy,
    n_trials: String(spec.n_trials_default),
    seed: String(spec.seed_default),
    initial_equity: spec.initial_equity,
    maintenance_margin_rate: spec.maintenance_margin_rate,
    min_equity_usd: spec.min_equity_usd,
    max_notional_per_symbol_usd: spec.max_notional_per_symbol_usd,
  };
}

function Metrics({ metrics }: { metrics: Fold["trading"] }) {
  if (metrics === null || metrics === undefined) return <span className="muted">—</span>;
  return (
    <span>
      {show(metrics.n_trades)} угод · {show(metrics.total_net_usd)} USDT · PF {show(metrics.profit_factor)}{" "}
      <FieldHelp id="metric.profit_factor" /> · просадка {show(metrics.max_drawdown_pct)}{" "}
      <FieldHelp id="metric.drawdown" /> · Sharpe {show(metrics.sharpe)} <FieldHelp id="metric.sharpe" /> · влучання{" "}
      {show(metrics.hit_rate)} <FieldHelp id="metric.hit_rate" />
    </span>
  );
}

function RecordView({ value }: { value: Record<string, unknown> }) {
  return (
    <ul>
      {Object.entries(value).map(([key, item]) => (
        <li key={key}>
          {key}: {show(item)}
        </li>
      ))}
    </ul>
  );
}

function SlippageView({ report }: { report: Slippage }) {
  return (
    <>
      <p className="muted">Рекомендація з режимів {report.calibration_modes.join(", ")}. Поточна модель не змінюється.</p>
      <ul>
        {report.legs.map((leg, index) => (
          <li key={`${show(leg.leg)}-${index}`}>
            {show(leg.leg)} · {show(leg.status)} · зараз {show(leg.current_atr)} · рекомендовано {show(leg.recommended_atr)} ·
            рядків {show(leg.rows)}
          </li>
        ))}
      </ul>
    </>
  );
}

function ApproveDialog({
  session,
  version,
  onClose,
  onDone,
  onError,
}: {
  session: Session;
  version: string;
  onClose: () => void;
  onDone: (card: Card) => void;
  onError: (caught: unknown) => void;
}) {
  const titleId = useId();
  const phraseRef = useRef<HTMLInputElement>(null);
  const sent = useRef(false);
  const [typed, setTyped] = useState("");
  const [token, setToken] = useState("");
  const [busy, setBusy] = useState(false);
  const [localError, setLocalError] = useState<string | null>(null);
  // The person types the phrase themselves, as in the other confirmation dialogs (the API checks it again).
  const phrase = normalizePhrase(`APPROVE MODEL ${version}`);
  const ready = normalizePhrase(typed) === phrase && token.trim() !== "" && !busy;

  useEffect(() => {
    phraseRef.current?.focus();
  }, []);

  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.key !== "Escape" || busy) return;
      event.preventDefault();
      onClose();
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [onClose, busy]);

  const submit = () => {
    if (!ready || sent.current) return;
    sent.current = true;
    setBusy(true);
    setLocalError(null);
    void apiSend<Card>(session, "POST", `/models/${encodeURIComponent(version)}/approve`, undefined, {
      "X-Confirm-Token": token.trim(),
      "X-Confirm-Phrase": encodeURIComponent(normalizePhrase(typed)),
    })
      .then(onDone)
      .catch((caught: unknown) => {
        if (caught instanceof ApiCallError && caught.status === 401) {
          onError(caught);
          return;
        }
        setLocalError(caught instanceof ApiCallError ? caught.message : "Запит не виконано");
      })
      .finally(() => {
        sent.current = false;
        setToken("");
        setBusy(false);
      });
  };
  const onEnter = (event: ReactKeyboardEvent<HTMLInputElement>) => {
    if (event.key !== "Enter") return;
    event.preventDefault();
    submit();
  };
  return (
    <div
      className="dialog-back"
      role="presentation"
      onClick={() => {
        if (!busy) onClose();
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
          Затвердити модель <FieldHelp id="action.approve_model" />
        </h2>
        {localError !== null ? <p className="banner banner--error">{localError}</p> : null}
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
            onKeyDown={onEnter}
          />
        </label>
        <label>
          Токен підтвердження
          <input
            type="password"
            autoComplete="off"
            value={token}
            onChange={(event) => setToken(event.target.value)}
            onKeyDown={onEnter}
          />
        </label>
        <p className="muted">Токен підтвердження лишається лише в цьому вікні і після команди стирається.</p>
        <div className="row-controls">
          <button type="button" onClick={onClose} disabled={busy}>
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

function normalizePhrase(value: string): string {
  return value.trim().split(/\s+/u).filter((part) => part !== "").join(" ");
}

function StatusHelp({ id }: { id: string | undefined }) {
  if (id === undefined) return null;
  return <FieldHelp id={id} />;
}

function show(value: unknown): string {
  if (value === null || value === undefined || value === "") return "—";
  if (Array.isArray(value)) return value.map((item) => show(item)).join(", ");
  if (typeof value === "string" || typeof value === "number" || typeof value === "boolean") return String(value);
  return "—";
}

function isJob(data: unknown): data is Job {
  return isRecord(data) && typeof data.id === "string" && typeof data.kind === "string" && typeof data.status === "string";
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function mergeJob(rows: Job[], incoming: Job): Job[] {
  const rest = rows.filter((row) => row.id !== incoming.id);
  return [incoming, ...rest];
}
