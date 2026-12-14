// «Захист → Emergency Stop» (T6.10, split out of the Risk screen in T6.16): stop, leave, and the protocol steps.
// Stopping is never disabled by the link or by another command in flight; leaving asks the backend, which
// demands a phrase and a token.
import { useCallback, useState } from "react";

import { apiGet, type Schemas, type Session } from "../api/client";
import { usePolled } from "../api/usePolled";
import { ConfirmDialog } from "../confirm/ConfirmDialog";
import { useConfirmedCommands } from "../confirm/command";
import type { UiError } from "../errors";
import { FieldHelp } from "../help/FieldHelp";
import { emergencyRunHelp, emergencyStepHelp, triggerHelp } from "../labels";
import { useShell } from "../shell/context";
import { ErrorBanner } from "../ui/ErrorBanner";
import { ModeChip } from "../ui/ModeChip";
import { Empty, Running, SourceState } from "../ui/States";
import { Time } from "../ui/Time";
import { Word } from "../ui/Word";
import { AccountSelect, useRiskStatus, useSelectedAccount, type Risk } from "./protection/shared";

type Progress = Schemas["EmergencyStepsOut"];

type Props = {
  session: Session;
  onUnauthorized: () => void;
};

const STEP_TITLES = [
  "Запис зупинки, нові входи заблоковано",
  "Скасування вхідних ордерів",
  "Закриття позицій",
  "Перевірка, що позицій немає",
  "Скасування захисних ордерів",
  "Звіт і завершення",
] as const;

export function EmergencyStopScreen({ session, onUnauthorized }: Props) {
  const [tick, setTick] = useState(0);
  const { allowed, stopTick, openStop } = useShell();
  const risks = useRiskStatus(session, onUnauthorized, tick + stopTick);
  const accounts = risks.data?.accounts ?? [];
  const { selected, choose } = useSelectedAccount(accounts, (row) => row.emergency_stop !== null);
  const accountId = selected?.account_id ?? null;
  const progress = usePolled(
    useCallback(
      () =>
        accountId === null
          ? Promise.resolve(null)
          : apiGet<Progress>(session, `/system/accounts/${accountId}/emergency-stop/steps`),
      [session, accountId],
    ),
    onUnauthorized,
    "Не вдалося прочитати кроки зупинки",
    { tick: tick + stopTick },
  );
  const [error, setError] = useState<UiError | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const commands = useConfirmedCommands(session, onUnauthorized, (text) => {
    setNotice(null);
    setError(text);
  });

  const activeStops = accounts.filter((row) => row.emergency_stop !== null);
  const exitAllReady = activeStops.length > 0 && activeStops.every((row) => row.emergency_stop?.status === "COMPLETED");

  function changed(text: string) {
    setNotice(text);
    setError(null);
    setTick((value) => value + 1);
  }

  function exitAll() {
    commands.send<Schemas["EmergencyReleaseAllResult"]>({
      command: "exit_emergency_stop",
      method: "POST",
      path: "/system/emergency-stop/release",
      title: "Вийти з Emergency Stop на цьому комп'ютері",
      helpId: "action.exit_emergency_stop",
      facts: activeStops.map((row) => `Акаунт: ${row.account_name} (${row.mode})`),
      done: (body) => changed(releaseAllText(body)),
    });
  }

  function exitOne(row: Risk) {
    commands.send<Schemas["EmergencyReleased"]>({
      command: "exit_emergency_stop",
      method: "POST",
      path: `/system/accounts/${row.account_id}/emergency-stop/release`,
      title: `Вийти з Emergency Stop: ${row.account_name}`,
      helpId: "action.exit_emergency_stop",
      facts: [`Акаунт: ${row.account_name} (${row.mode})`],
      done: (body) => changed(releasedText(body)),
    });
  }

  return (
    <div className="stack">
      <h2>Emergency Stop</h2>
      <ErrorBanner error={error} onDismiss={() => setError(null)} />
      {notice !== null ? (
        <p className="banner banner--ok" role="status">
          {notice}
        </p>
      ) : null}
      <Running title={commands.running} />
      <SourceState data={risks.data} error={risks.error} />

      <section className="card">
        <div className="row-controls">
          <button
            type="button"
            className="button-danger"
            disabled={commands.prompt !== null}
            onClick={() => openStop("all")}
          >
            Зупинити все
          </button>
          <FieldHelp id="action.stop_all" />
          <button
            type="button"
            disabled={commands.locked || !exitAllReady || !allowed("exit_emergency_stop")}
            onClick={exitAll}
          >
            Вийти з усіх
          </button>
          <FieldHelp id="action.exit_emergency_stop" />
        </div>
        {risks.data !== null && risks.error === null && activeStops.length === 0 ? (
          <p className="muted">Активної аварійної зупинки немає.</p>
        ) : null}
        {activeStops.length > 0 ? <p>Зупинені: {activeStops.map((row) => row.account_name).join(", ")}.</p> : null}
        {activeStops.length > 0 && !exitAllReady ? (
          <p className="muted">
            Вихід усіх доступний, коли кожен активний запуск виконано. Виконаний акаунт можна відпустити окремо.
          </p>
        ) : null}
      </section>

      {risks.data !== null && accounts.length === 0 ? (
        <Empty title="Акаунтів ще немає">Кнопка «Зупинити все» працює й без списку акаунтів.</Empty>
      ) : null}
      {selected !== null ? (
        <>
          <AccountSelect accounts={accounts} value={selected.account_id} onChange={choose} />
          <StopState
            row={selected}
            locked={commands.locked}
            stopLocked={commands.prompt !== null}
            exitAllowed={allowed("exit_emergency_stop")}
            onStop={() => openStop(selected.account_id)}
            onExit={() => exitOne(selected)}
          />
          <SourceState data={progress.data} error={progress.error} />
          <ProgressView progress={progress.data} />
        </>
      ) : null}

      {commands.prompt !== null ? (
        <ConfirmDialog prompt={commands.prompt} onClose={commands.close} onUnauthorized={onUnauthorized} />
      ) : null}
    </div>
  );
}

function StopState({
  row,
  locked,
  stopLocked,
  exitAllowed,
  onStop,
  onExit,
}: {
  row: Risk;
  locked: boolean;
  stopLocked: boolean;
  exitAllowed: boolean;
  onStop: () => void;
  onExit: () => void;
}) {
  const stop = row.emergency_stop;
  const exitReady = stop?.status === "COMPLETED";
  return (
    <section className="card">
      <h2>
        {row.account_name} <ModeChip mode={row.mode} />
      </h2>
      {stop !== null ? (
        <p>
          <strong>
            Emergency Stop: <Word id={emergencyRunHelp(stop.status)} code={stop.status} />
          </strong>{" "}
          · крок {stop.current_step} з {STEP_TITLES.length} · причина{" "}
          <Word id={triggerHelp(stop.trigger)} code={stop.trigger} /> <FieldHelp id="column.emergency.trigger" /> · з{" "}
          <Time ms={stop.started_at_ms} />
          {stop.completed_at_ms !== null ? (
            <>
              {" "}
              · завершено <Time ms={stop.completed_at_ms} />
            </>
          ) : null}
        </p>
      ) : (
        <p className="muted">Emergency Stop не активний.</p>
      )}
      <div className="row-controls">
        <button type="button" className="button-danger" disabled={stopLocked} onClick={onStop}>
          Зупинити акаунт
        </button>
        <FieldHelp id="action.emergency_stop" />
        <button type="button" disabled={locked || !exitReady || !exitAllowed} onClick={onExit}>
          Вийти з Emergency Stop
        </button>
        <FieldHelp id="action.exit_emergency_stop" />
      </div>
      {stop !== null && !exitReady ? (
        <p className="muted">Вихід з'явиться, коли запуск буде виконано. Підтвердження до того не питаємо.</p>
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
                <th>Код помилки</th>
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
                    <Word id={emergencyStepHelp(step.status)} code={step.status} />
                  </td>
                  <td>{step.error ?? (step.status === "FAILED" ? "текст приховано" : "—")}</td>
                  <td>
                    <Time ms={step.started_at_ms} />
                  </td>
                  <td>
                    <Time ms={step.finished_at_ms} />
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

function releasedText(body: Schemas["EmergencyReleased"]): string {
  const left = body.left.length === 0 ? "" : ` Ботів ще в аварійній зупинці: ${body.left.length}.`;
  return `Акаунт вийшов з Emergency Stop.${left} Боти, що зупинились, самі не стартують.`;
}

function releaseAllText(body: Schemas["EmergencyReleaseAllResult"]): string {
  return `Вийшли: ${body.released.length}. Відхилено: ${body.refused.length}. Пропущено: ${body.skipped.length}.`;
}
