import { useCallback, useEffect, useState } from "react";

import { ApiCallError, apiGet, apiList, apiSend, type Schemas, type Session } from "../api/client";
import { openUiSocket } from "../api/socket";
import { usePolled } from "../api/usePolled";
import { ApproveModelDialog } from "../confirm/ApproveModelDialog";
import { ConfirmDialog } from "../confirm/ConfirmDialog";
import { useConfirmedCommands } from "../confirm/command";
import { asError, type UiError } from "../errors";
import { formatDecimal, formatPercent, formatUsdt } from "../format";
import { FieldHelp } from "../help/FieldHelp";
import { codeHelp, jobStatusHelp, modelStatusHelp, trialStateHelp } from "../labels";
import { useShell } from "../shell/context";
import { ErrorBanner } from "../ui/ErrorBanner";
import { MechanicalChip } from "../ui/MechanicalChip";
import { Empty, Running, SourceState, Truncated } from "../ui/States";
import { Time } from "../ui/Time";
import { Word, wordFor } from "../ui/Word";
import { ResearchOverview, ResearchPage } from "./Research";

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

/** Whom the mark stopped, as the backend reports it (`null` — it could not find out). */
function stoppedBy({ stopped_models: models, stopped_bots: bots }: Invalidated): string {
  if (models === null || bots === null) {
    return "Не вдалося з'ясувати, які моделі це зупинило: перевірте моделі своїх ботів";
  }
  if (models.length === 0) return "Жодної допущеної моделі це не зачепило";
  const names = bots.map((bot) => `${bot.symbol} (${bot.mode}, модель ${bot.model_version})`);
  const affected = names.length === 0 ? "Активних ботів із ними немає" : `Боти: ${names.join("; ")}`;
  return `Більше не відкривають угод моделі: ${models.join(", ")}. ${affected}`;
}

export function Studio({ session, onUnauthorized }: Props) {
  const spec = usePolled(
    useCallback(() => apiGet<Spec>(session, "/jobs/optuna/spec"), [session]),
    onUnauthorized,
    "Не вдалося прочитати параметри пошуку",
  );
  const jobs = usePolled(
    useCallback(() => apiList<Job>(session, "/jobs?kind=optuna_meta"), [session]),
    onUnauthorized,
    "Не вдалося прочитати задачі",
  );
  const journal = usePolled(
    useCallback(() => apiGet<Journal>(session, "/models/journal"), [session]),
    onUnauthorized,
    "Не вдалося прочитати журнал",
  );
  const experiments = usePolled(
    useCallback(() => apiList<Experiment>(session, "/models/experiments"), [session]),
    onUnauthorized,
    "Не вдалося прочитати експерименти",
  );
  const models = usePolled(
    useCallback(() => apiList<Model>(session, "/models"), [session]),
    onUnauthorized,
    "Не вдалося прочитати моделі",
  );
  const [experimentId, setExperimentId] = useState<string | null>(null);
  const trials = usePolled(
    useCallback(
      () =>
        experimentId === null
          ? Promise.resolve(null)
          : apiList<Trial>(session, `/models/experiments/${encodeURIComponent(experimentId)}/trials`),
      [session, experimentId],
    ),
    onUnauthorized,
    "Не вдалося прочитати спроби",
    { intervalMs: null },
  );
  const [modelVersion, setModelVersion] = useState<string | null>(null);
  const card = usePolled(
    useCallback(
      () =>
        modelVersion === null
          ? Promise.resolve(null)
          : apiGet<Card>(session, `/models/${encodeURIComponent(modelVersion)}`),
      [session, modelVersion],
    ),
    onUnauthorized,
    "Не вдалося прочитати модель",
    { intervalMs: null },
  );
  const slippage = usePolled(
    useCallback(() => readSlippage(session, modelVersion), [session, modelVersion]),
    onUnauthorized,
    "Не вдалося прочитати звіт прослизання",
    { intervalMs: null },
  );
  const [form, setForm] = useState<FormState | null>(null);
  const [trialId, setTrialId] = useState<number | null>(null);
  // What a command answered; every list keeps its own failure.
  const [error, setError] = useState<UiError | null>(null);
  const { allowed } = useShell();
  const [running, setRunning] = useState<string | null>(null);
  const busy = running !== null;
  const [approveOpen, setApproveOpen] = useState(false);
  const [reason, setReason] = useState("");
  const [notice, setNotice] = useState<string | null>(null);
  const [researchId, setResearchId] = useState<string | null>(null);
  const commands = useConfirmedCommands(session, onUnauthorized, (text) => {
    setNotice(null);
    setError(text);
  });

  const specData = spec.data;
  useEffect(() => {
    if (specData !== null) setForm((current) => current ?? formFrom(specData));
  }, [specData]);

  const updateJobs = jobs.update;
  useEffect(() => {
    let stop = false;
    const close = openUiSocket(
      session,
      ["jobs"],
      (channel, data) => {
        if (channel !== "jobs" || !isJob(data) || data.kind !== "optuna_meta") return;
        updateJobs((listing) => ({ ...listing, items: mergeJob(listing.items, data) }));
      },
      () => {
        if (!stop) onUnauthorized();
      },
    );
    return () => {
      stop = true;
      close();
    };
  }, [session, onUnauthorized, updateJobs]);

  const fail = (caught: unknown) => {
    if (caught instanceof ApiCallError && caught.status === 401) {
      onUnauthorized();
      return;
    }
    setError(asError(caught, "Команда не виконалась"));
  };

  const enqueue = () => {
    if (form === null) return;
    const nTrials = Number(form.n_trials);
    const seed = Number(form.seed);
    if (!Number.isInteger(nTrials) || !Number.isInteger(seed)) {
      setError("Кількість спроб і seed мають бути цілими числами");
      return;
    }
    setRunning("постановка пошуку");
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
        updateJobs((listing) => ({ ...listing, items: mergeJob(listing.items, job) }));
        setError(null);
      })
      .catch(fail)
      .finally(() => setRunning(null));
  };

  const command = (jobId: string, action: "cancel" | "resume") => {
    setRunning(action === "cancel" ? "скасування задачі" : "продовження задачі");
    void apiSend<Job>(session, "POST", `/jobs/${jobId}/${action}`)
      .then((job) => {
        updateJobs((listing) => ({ ...listing, items: mergeJob(listing.items, job) }));
        setError(null);
      })
      .catch(fail)
      .finally(() => setRunning(null));
  };

  const trialRows = trials.data?.items ?? [];
  const selectedTrial = trialRows.find((trial) => trial.id === trialId) ?? trialRows[0] ?? null;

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
      command: "invalidate_trial",
      method: "POST",
      path: `/models/trials/${encodeURIComponent(String(trial.id))}/invalidate`,
      body,
      title: `Позначити спробу ${trial.trial_no} недійсною`,
      helpId: "action.invalidate_trial",
      facts: [
        `Експеримент: ${experimentId ?? "—"}`,
        `Спроба №${trial.trial_no} (id ${trial.id}) · ${wordFor(trialStateHelp(trial.state), trial.state)}`,
        `Причина: ${reason}`,
      ],
      done: (result) => {
        trials.update((listing) =>
          listing === null
            ? listing
            : {
                ...listing,
                items: listing.items.map((row) => (row.id === result.trial_id ? { ...row, invalidated: true } : row)),
              },
        );
        setReason("");
        setNotice(`Спробу id ${result.trial_id} позначено недійсною: ${result.reason}. ${stoppedBy(result)}`);
        setError(null);
      },
    });
  };

  if (researchId !== null) {
    return (
      <ResearchPage
        session={session}
        onUnauthorized={onUnauthorized}
        experimentId={researchId}
        onBack={() => setResearchId(null)}
      />
    );
  }

  const jobRows = jobs.data?.items ?? [];
  const experimentRows = experiments.data?.items ?? [];
  const modelRows = models.data?.items ?? [];
  const shownCard = modelVersion === null ? null : card.data;

  return (
    <div className="stack">
      <ErrorBanner error={error} onDismiss={() => setError(null)} />
      <Running title={running ?? commands.running} />
      {notice !== null ? (
        <p className="banner banner--ok" role="status">
          {notice}
        </p>
      ) : null}
      {jobs.data?.truncated || experiments.data?.truncated || models.data?.truncated || trials.data?.truncated ? (
        <Truncated what="задачі, експерименти, спроби чи моделі в «Інструментах»" />
      ) : null}
      <ResearchOverview session={session} onUnauthorized={onUnauthorized} onOpen={setResearchId} />
      <details className="tools">
        <summary>Інструменти: пошук Optuna, задачі, журнал спроб, моделі</summary>
        <div className="stack">
          <p className="muted">
            Пошук записує спроби в журнал і не відкриває hold-out. Статус CANDIDATE з'являється після допуску й
            перенавчання. Тут його можна переглянути і затвердити.
          </p>
          <section className="cards">
            <article className="card">
              <h2>
                Спроби журналу <FieldHelp id="ml.trial_count" />
              </h2>
              <SourceState data={journal.data} error={journal.error} />
              {journal.data !== null ? <p>{journal.data.trial_count}</p> : null}
            </article>
            <article className="card">
              <h2>
                Відкриття hold-out <FieldHelp id="ml.holdout_openings" />
              </h2>
              {journal.data !== null && journal.data.openings.length === 0 ? (
                <p className="muted">Ще не відкривали.</p>
              ) : null}
              <ul>
                {journal.data?.openings.map((item) => (
                  <li key={`${item.holdout_from_ms}:${item.holdout_to_ms}`}>
                    {item.openings} із {item.limit} · <Time ms={item.holdout_from_ms} /> — <Time ms={item.holdout_to_ms} />
                  </li>
                ))}
              </ul>
            </article>
          </section>

          <section>
            <h2>Пошук Optuna</h2>
            <SourceState data={spec.data} error={spec.error} />
            {spec.data !== null && form !== null ? (
              <>
                <p>
                  Символи: {spec.data.symbols.join(", ")}. Торговий: {spec.data.trading_symbol}.
                </p>
                <p>
                  Таргет <FieldHelp id="ml.tp_atr_mult" /> {show(spec.data.target.tp_atr_mult)} ·{" "}
                  <FieldHelp id="ml.sl_atr_mult" /> {show(spec.data.target.sl_atr_mult)} · <FieldHelp id="ml.horizon_bars" />{" "}
                  {show(spec.data.target.horizon_bars)}
                </p>
                <p>
                  Діапазони <FieldHelp id="ml.optuna_ranges" /> {show(spec.data.ranges.num_leaves)} листя, глибина{" "}
                  {show(spec.data.ranges.max_depth)}, спроб {spec.data.n_trials_min}–{spec.data.n_trials_max}.
                </p>
                <p>
                  Поріг вигоди <FieldHelp id="ml.min_edge" /> {spec.data.min_edge_atr} ATR. Поріг імовірності{" "}
                  <FieldHelp id="ml.min_confidence" /> {spec.data.min_confidence}. Пошук їх не змінює.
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
                      {spec.data.strategies.map((item) => (
                        <option key={item.name} value={item.name}>
                          {wordFor(codeHelp("strategy", item.name), item.name)}
                        </option>
                      ))}
                    </select>
                  </label>
                  <label>
                    Кількість спроб
                    <input value={form.n_trials} onChange={(event) => setForm({ ...form, n_trials: event.target.value })} />
                  </label>
                  <label>
                    Зерно випадковості (seed)
                    <input value={form.seed} onChange={(event) => setForm({ ...form, seed: event.target.value })} />
                  </label>
                  <label>
                    Капітал бектесту, USDT
                    <input
                      value={form.initial_equity}
                      onChange={(event) => setForm({ ...form, initial_equity: event.target.value })}
                    />
                  </label>
                  <label>
                    Ставка підтримувальної маржі, частка (= {formatPercent(form.maintenance_margin_rate)})
                    <input
                      value={form.maintenance_margin_rate}
                      onChange={(event) => setForm({ ...form, maintenance_margin_rate: event.target.value })}
                    />
                  </label>
                  <label>
                    Мінімальний капітал, USDT
                    <input
                      value={form.min_equity_usd}
                      onChange={(event) => setForm({ ...form, min_equity_usd: event.target.value })}
                    />
                  </label>
                  <label>
                    Стеля номіналу на символ, USDT
                    <input
                      value={form.max_notional_per_symbol_usd}
                      onChange={(event) => setForm({ ...form, max_notional_per_symbol_usd: event.target.value })}
                    />
                  </label>
                  <button type="button" disabled={busy || !allowed("start_search")} onClick={enqueue}>
                    Поставити пошук
                  </button>
                </div>
              </>
            ) : null}
          </section>

          <section>
            <h2>Задачі пошуку</h2>
            <SourceState data={jobs.data} error={jobs.error} />
            {jobs.data !== null && jobRows.length === 0 ? (
              <Empty title="Задач пошуку ще не було">
                Задача з'являється після «Поставити пошук». Виконує її воркер — окремий процес.
              </Empty>
            ) : null}
            <div className="table-wrap" hidden={jobRows.length === 0}>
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
                  {jobRows.map((job) => (
                    <tr key={job.id}>
                      <td>
                        <Word id={jobStatusHelp(job.status)} code={job.status} />
                        {job.error !== null ? <span className="muted"> {job.error}</span> : null}
                      </td>
                      <td>
                        {formatPercent(job.progress)}
                        {job.progress_message !== null ? <span className="muted"> {job.progress_message}</span> : null}
                      </td>
                      <td>{job.attempt}</td>
                      <td><Time ms={job.created_at_ms} /></td>
                      <td>
                        {job.status === "QUEUED" || job.status === "RUNNING" ? (
                          <button type="button" disabled={busy} onClick={() => command(job.id, "cancel")}>
                            Скасувати
                          </button>
                        ) : null}
                        {job.status === "FAILED" || job.status === "CANCELED" ? (
                          <button type="button" disabled={busy || !allowed("resume_job")} onClick={() => command(job.id, "resume")}>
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
            <SourceState data={experiments.data} error={experiments.error} />
            {experiments.data !== null && experimentRows.length === 0 ? (
              <Empty title="У журналі ще немає експериментів">
                Експеримент з'являється після пошуку Optuna або прогону досліджень з терміналу.
              </Empty>
            ) : null}
            <div className="table-wrap" hidden={experimentRows.length === 0}>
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
                  {experimentRows.map((row) => (
                    <tr key={row.id}>
                      <td>
                        <button type="button" onClick={() => setExperimentId(row.id)}>
                          {row.id}
                        </button>
                      </td>
                      <td>
                        {row.research_line}{" "}
                        <span className="muted">{wordFor(codeHelp("label_type", row.label_type), row.label_type)}</span>
                      </td>
                      <td>{row.trial_count}</td>
                      <td>{formatDecimal(row.dsr, 4)}</td>
                      <td>{formatDecimal(row.pbo, 4)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            {experimentId === null && experimentRows.length > 0 ? (
              <p className="muted">Оберіть експеримент, щоб побачити фолди.</p>
            ) : null}
            {experimentId !== null ? <SourceState data={trials.data} error={trials.error} /> : null}
            {experimentId !== null && trials.data !== null && trialRows.length === 0 ? (
              <p className="muted">В цьому експерименті спроб немає.</p>
            ) : null}
            {trialRows.length > 0 ? (
              <label>
                <span className="label-line">
                  Спроба <FieldHelp id="column.ml.trial" />
                </span>
                <select
                  value={selectedTrial?.id ?? ""}
                  onChange={(event) => setTrialId(Number(event.target.value))}
                >
                  {trialRows.map((trial) => (
                    <option key={trial.id} value={trial.id}>
                      {trial.trial_no} · {wordFor(trialStateHelp(trial.state), trial.state)}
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
                Спробу позначено недійсною: вона лишається в N для DSR, але не входить у PBO і не може стати моделлю.{" "}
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
                          <div className="muted"><Time ms={fold.test_start_ms} /></div>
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
            {selectedTrial !== null ? (
              <p>
                Стан спроби: <Word id={trialStateHelp(selectedTrial.state)} code={selectedTrial.state} />
              </p>
            ) : null}
          </section>

          <section>
            <h2>Моделі</h2>
            <SourceState data={models.data} error={models.error} />
            {models.data !== null && modelRows.length === 0 ? (
              <Empty title="Моделей ще немає">
                Модель з'являється після допуску спроби на hold-out і перенавчання. Пошук Optuna сам моделі не створює.
              </Empty>
            ) : null}
            <div className="table-wrap" hidden={modelRows.length === 0}>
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
                  {modelRows.map((row) => (
                    <tr key={row.model_version}>
                      <td>
                        <button type="button" onClick={() => setModelVersion(row.model_version)}>
                          {row.model_version}
                        </button>
                      </td>
                      <td>
                        <Word id={modelStatusHelp(row.status)} code={row.status} />{" "}
                        <MechanicalChip show={row.mechanical && row.status !== "MECHANICAL"} />
                      </td>
                      <td>{row.trade_symbol}</td>
                      <td>{formatDecimal(num(row.metrics?.dsr), 4)}</td>
                      <td>{formatDecimal(num(row.metrics?.pbo), 4)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            {modelVersion !== null ? <SourceState data={card.data} error={card.error} /> : null}
            {shownCard !== null ? (
              <article className="card">
                <h3>{shownCard.model_version}</h3>
                <p>
                  <Word id={modelStatusHelp(shownCard.status)} code={shownCard.status} /> ·{" "}
                  {wordFor(codeHelp("label_type", shownCard.label_type), shownCard.label_type)}
                  {shownCard.git_dirty ? " · код був незакомічений" : ""} <MechanicalChip show={shownCard.mechanical && shownCard.status !== "MECHANICAL"} />
                </p>
                <p>
                  Вигода {show(shownCard.decision_rule?.min_edge_atr)} ATR <FieldHelp id="ml.min_edge" /> · імовірність{" "}
                  {show(shownCard.decision_rule?.min_confidence)} <FieldHelp id="ml.min_confidence" />
                </p>
                <p>
                  N до відкриття: {shownCard.n_trials_total ?? "—"} · hold-out PF{" "}
                  {formatDecimal(num(shownCard.metrics?.holdout_net_pf), 3)} <FieldHelp id="metric.profit_factor" />
                </p>
                <h3>
                  Коридор <FieldHelp id="ml.corridor" />
                </h3>
                {shownCard.mechanical ? (
                  <p className="muted">
                    Для механічного артефакту коридору немає: результати угод записуються без порогу. Ліміти ризику діють.
                  </p>
                ) : shownCard.live_corridor === null ? (
                  <p className="muted">Коридору ще немає: він з'являється, коли модель стає кандидатом.</p>
                ) : (
                  <CorridorView value={shownCard.live_corridor} />
                )}
                <h3>
                  Прослизання <FieldHelp id="metric.slippage_report" />
                </h3>
                <SourceState data={slippage.data} error={slippage.error} />
                {slippage.data !== null && slippage.data.report === null ? (
                  <p className="muted">Звіту немає.</p>
                ) : null}
                {slippage.data?.report ? <SlippageView report={slippage.data.report} /> : null}
                {shownCard.status === "CANDIDATE" && shownCard.label_type !== "direct" ? (
                  <button type="button" onClick={() => setApproveOpen(true)}>
                    Затвердити <FieldHelp id="action.approve_model" />
                  </button>
                ) : null}
              </article>
            ) : null}
          </section>
        </div>
      </details>
      {approveOpen && shownCard !== null ? (
        <ApproveModelDialog
          session={session}
          version={shownCard.model_version}
          onClose={() => setApproveOpen(false)}
          onDone={(next) => {
            card.update(() => next);
            models.update((listing) => ({
              ...listing,
              items: listing.items.map((row) =>
                row.model_version === next.model_version ? { ...row, status: next.status } : row,
              ),
            }));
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
      {show(metrics.n_trades)} угод · {formatUsdt(num(metrics.total_net_usd))} · PF{" "}
      {formatDecimal(num(metrics.profit_factor), 3)} <FieldHelp id="metric.profit_factor" /> · просадка{" "}
      {formatPercent(num(metrics.max_drawdown_pct))} <FieldHelp id="metric.drawdown" /> · Sharpe{" "}
      {formatDecimal(num(metrics.sharpe), 3)} <FieldHelp id="metric.sharpe" /> · влучання{" "}
      {formatPercent(num(metrics.hit_rate))} <FieldHelp id="metric.hit_rate" />
    </span>
  );
}

// The corridor of the model: for each count of live trades, the low bound of the summed R.
function CorridorView({ value }: { value: Record<string, unknown> }) {
  const { n_trades: counts, p5_cum_r: bounds, max_loss_streak: streak } = value;
  if (!Array.isArray(counts) || !Array.isArray(bounds) || counts.length !== bounds.length) {
    return <p className="muted">Коридор записаний у невідомому форматі.</p>;
  }
  return (
    <>
      <p>Найдовша серія збитків у коридорі: {show(streak)}.</p>
      <details>
        <summary>Нижні межі за кількістю угод ({counts.length})</summary>
        <div className="table-wrap scroll-box">
          <table>
            <thead>
              <tr>
                <th>Угод</th>
                <th>Нижня межа суми (5-й перцентиль), R</th>
              </tr>
            </thead>
            <tbody>
              {counts.map((count: unknown, index) => (
                <tr key={index}>
                  <td>{show(count)}</td>
                  <td>{formatDecimal(num(bounds[index]), 2)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </details>
    </>
  );
}

function SlippageView({ report }: { report: Slippage }) {
  return (
    <>
      <p className="muted">
        Рекомендація рахується з режимів {report.calibration_modes.join(", ")}. Поточна модель не змінюється.
      </p>
      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Нога</th>
              <th>Висновок</th>
              <th>Зараз, ATR</th>
              <th>Рекомендовано, ATR</th>
              <th>Вчасних угод</th>
            </tr>
          </thead>
          <tbody>
            {report.legs.map((leg, index) => (
              <tr key={`${show(leg.leg)}-${index}`}>
                <td>
                  <Word id={codeHelp("slippage.leg", show(leg.leg))} code={show(leg.leg)} hint={false} />
                </td>
                <td>
                  <Word id={codeHelp("slippage", show(leg.status))} code={show(leg.status)} />
                </td>
                <td>{show(leg.current_atr)}</td>
                <td>{show(leg.recommended_atr)}</td>
                <td>{show(leg.rows)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </>
  );
}

function show(value: unknown): string {
  if (value === null || value === undefined || value === "") return "—";
  if (Array.isArray(value)) return value.map((item) => show(item)).join(", ");
  if (typeof value === "string" || typeof value === "number" || typeof value === "boolean") return String(value);
  return "—";
}

// A model without a report (nothing traded yet) is an answer, not a failure.
async function readSlippage(session: Session, version: string | null): Promise<{ report: Slippage | null }> {
  if (version === null) return { report: null };
  try {
    return { report: await apiGet<Slippage>(session, `/models/${encodeURIComponent(version)}/slippage`) };
  } catch (caught) {
    if (caught instanceof ApiCallError && (caught.status === 404 || caught.status === 409)) return { report: null };
    throw caught;
  }
}

// An untyped metric from the API as a decimal string, or null.
function num(value: unknown): string | null {
  if (typeof value === "string") return value;
  return typeof value === "number" ? String(value) : null;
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
