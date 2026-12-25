// «Огляд», first block: what needs attention, why, and what to do (T6.17, b3-ui.md E6). The backend collects the items
// and the state of every source; this block only shows them. What it may claim is decided in ./attention.ts.
import { useCallback, useEffect, useReducer, useState } from "react";

import { apiGet, type Schemas, type Session } from "../api/client";
import { usePolled } from "../api/usePolled";
import type { ConfirmedCommands } from "../confirm/command";
import { FieldHelp } from "../help/FieldHelp";
import { helpEntries } from "../help/resolve";
import { useShell } from "../shell/context";
import { NAV_GROUPS } from "../shell/nav";
import { Loading, SourceState } from "../ui/States";
import { ModeChip } from "../ui/ModeChip";
import { Time } from "../ui/Time";
import { Word, wordFor } from "../ui/Word";
import {
  ageMs,
  countBySeverity,
  moment,
  needsRestartOrder,
  objectName,
  SEVERITY_LABELS,
  verdict,
  watchAge,
  type Attention,
  type AttentionItem,
  type Severity,
} from "./attention";

type Action = Schemas["AttentionAction"];
type Release = (bot: { id: string; symbol: string; mode: string }, reason: string) => void;

type Props = {
  session: Session;
  onUnauthorized: () => void;
  commands: ConfirmedCommands;
  // The same command as the button in the table of bots, with the same confirmation for Live.
  onRelease: Release;
  onDone: (notice: string) => void;
  // Grows after a command of the screen: the list is read again at once.
  tick: number;
};

const CHIPS: Record<Severity, string> = { CRITICAL: "chip chip--bad", WARNING: "chip chip--warn", INFO: "chip" };

export function AttentionBlock({ session, onUnauthorized, commands, onRelease, onDone, tick }: Props) {
  const wakes = useAgeWatch();
  const source = usePolled(
    useCallback(async () => {
      // The age counts from the request: an answer that took long is as old as its question.
      const askedAt = moment();
      return { askedAt, body: await apiGet<Attention>(session, "/system/attention") };
    }, [session]),
    onUnauthorized,
    "Не вдалося прочитати «Потребує уваги»",
    // Both only grow, so their sum changes with either.
    { tick: tick + wakes },
  );
  const [openedAt] = useState(moment);
  const health = useShell().link.health;
  const answer = source.data?.body ?? null;
  const state = verdict({
    answer,
    failed: source.error !== null,
    health,
    // The clocks are read here, at render, and not kept in state (`ageMs`).
    ageMs: ageMs(source.data?.askedAt ?? openedAt, moment()),
    hidden: document.visibilityState === "hidden",
  });
  const unchecked = answer?.sources.filter((row) => !row.checked) ?? [];
  const checked = answer?.sources.filter((row) => row.checked) ?? [];

  return (
    <section className="attention" aria-labelledby="attention-title">
      <h2 id="attention-title">Потребує уваги</h2>
      {source.error !== null ? <SourceState data={answer} error={source.error} /> : null}
      {state === "loading" ? <Loading /> : null}
      {state === "no_data" && source.error === null ? (
        <p className="banner banner--warn" role="status">
          Бекенд не відповідає: чи все гаразд, невідомо.
        </p>
      ) : null}
      {state === "stale" && source.error === null ? (
        <p className="banner banner--warn" role="status">
          Свіжих даних немає: нижче — останні отримані, вони могли застаріти.
        </p>
      ) : null}
      {state === "empty" ? (
        <p className="banner" role="status">
          Тут поки порожньо: акаунтів біржі ще немає, тож позиції, боти й захист не перевіряються.
        </p>
      ) : null}
      {state === "items" && answer !== null ? <p role="status">{countBySeverity(answer.items)}</p> : null}
      {state === "unchecked" ? (
        <p className="banner banner--warn" role="status">
          У перевіреному проблем немає, але перевірено не все.
        </p>
      ) : null}
      {state === "all_clear" ? (
        <p className="banner banner--ok" role="status">
          Усе гаразд
        </p>
      ) : null}
      {answer !== null && answer.items.length > 0 ? (
        <ul className="attention__items">
          {answer.items.map((item) => (
            <Item
              key={`${item.source}|${item.code}|${item.object.id}`}
              item={item}
              commands={commands}
              onRelease={onRelease}
              onDone={onDone}
            />
          ))}
        </ul>
      ) : null}
      {unchecked.length > 0 ? (
        <ul className="attention__unchecked">
          {unchecked.map((row) => (
            <li key={row.source}>
              Не вдалося перевірити: <Word id={`status.attention.source.${row.source}`} code={row.source} /> —{" "}
              <Word id={`status.attention.reason.${row.reason ?? "unexpected"}`} code={row.reason ?? "unexpected"} />
            </li>
          ))}
        </ul>
      ) : null}
      {answer !== null ? (
        <p className="muted">
          Перевірено о <Time ms={answer.as_of_ms} />
          {checked.length > 0
            ? `: ${checked.map((row) => wordFor(`status.attention.source.${row.source}`, row.source)).join(", ")}.`
            : "."}
        </p>
      ) : null}
    </section>
  );
}

function Item({ item, commands, onRelease, onDone }: { item: AttentionItem } & Pick<Props, "commands" | "onRelease" | "onDone">) {
  const { object } = item;
  const subject = [object.symbol, objectName(item), object.account_name].filter((part) => part !== null).join(" · ");
  const action = helpEntries[item.help_id]?.action;
  const why = helpEntries[item.help_id]?.short;
  return (
    <li className="attention__item">
      <p>
        <span className={CHIPS[item.severity]}>{SEVERITY_LABELS[item.severity]}</span>{" "}
        <strong>
          <Word id={item.help_id} code={item.code} hint={false} />
        </strong>
        {subject !== "" ? ` — ${subject}` : ""} {object.mode !== null ? <ModeChip mode={object.mode} /> : null}
        {item.count > 1 ? <span className="muted"> ×{item.count}</span> : null}
        {item.acknowledged === true ? <span className="muted"> підтверджено</span> : null}
        {item.since_ms !== null ? (
          <span className="muted">
            {" "}
            з <Time ms={item.since_ms} />
          </span>
        ) : null}
      </p>
      {why !== undefined ? <p className="muted">{why}</p> : null}
      {item.text !== null ? <p className="attention__text">{item.text}</p> : null}
      {action !== undefined ? (
        <p>
          <strong>Що зробити:</strong> {action}
          {needsRestartOrder(action) ? (
            <>
              {" "}
              Як перезапустити: <FieldHelp id="action.restart_process" />
            </>
          ) : null}
        </p>
      ) : null}
      {item.actions.length > 0 ? (
        <p className="attention__actions">
          {item.actions.map((row) => (
            <ActionButton
              key={`${row.kind}|${row.screen ?? ""}`}
              action={row}
              item={item}
              label={subject === "" ? wordFor(item.help_id, item.code) : subject}
              commands={commands}
              onRelease={onRelease}
              onDone={onDone}
            />
          ))}
        </p>
      ) : null}
    </li>
  );
}

function ActionButton({
  action,
  item,
  label,
  commands,
  onRelease,
  onDone,
}: { action: Action; item: AttentionItem; label: string } & Pick<Props, "commands" | "onRelease" | "onDone">) {
  const { allowed, openScreen } = useShell();
  const { target } = action;
  switch (action.kind) {
    case "open_screen": {
      const screen = NAV_GROUPS.flatMap((group) => group.items).find((entry) => entry.id === action.screen);
      if (screen === undefined) return null;
      return (
        <button type="button" onClick={() => openScreen(screen.id)}>
          Відкрити «{screen.label}»
        </button>
      );
    }
    case "release_pause": {
      const { id, symbol, mode } = item.object;
      if (target === null || symbol === null || mode === null) return null;
      return (
        <span>
          <button
            type="button"
            disabled={commands.locked || !allowed("release_pause")}
            aria-label={`Зняти «${wordFor(item.help_id, item.code)}» для ${symbol}`}
            onClick={() => onRelease({ id, symbol, mode }, target)}
          >
            Зняти
          </button>{" "}
          <FieldHelp id="action.release_pause" />
        </span>
      );
    }
    case "ack_alert":
      if (target === null) return null;
      return (
        <span>
          <button
            type="button"
            disabled={commands.locked || !allowed("ack_alert")}
            aria-label={`Підтвердити сповіщення «${wordFor(item.help_id, item.code)}»: ${label}`}
            onClick={() =>
              commands.send<Schemas["AlertAcknowledged"]>({
                command: "ack_alert",
                method: "POST",
                path: `/system/alerts/${encodeURIComponent(target)}/ack`,
                title: "Підтвердити сповіщення",
                helpId: "action.ack_alert",
                done: () => onDone("Сповіщення підтверджено: повторів у Telegram не буде, сам стан це не змінює."),
              })
            }
          >
            Підтвердити
          </button>{" "}
          <FieldHelp id="action.ack_alert" />
        </span>
      );
    case "reconcile":
      if (target === null) return null;
      return (
        <span>
          <button
            type="button"
            disabled={commands.locked || !allowed("reconcile")}
            aria-label={`Звірити з біржею: ${label}`}
            onClick={() =>
              commands.send<Schemas["ReconcileRequested"]>({
                command: "reconcile",
                method: "POST",
                path: `/system/accounts/${encodeURIComponent(target)}/reconcile`,
                title: `Звірити з біржею: ${label}`,
                helpId: "action.reconcile",
                done: () => onDone("Звірку запущено: результат буде видно за кілька секунд."),
              })
            }
          >
            Звірити
          </button>{" "}
          <FieldHelp id="action.reconcile" />
        </span>
      );
  }
}

// Renders the block as time passes; the number grows each time the tab is shown again.
function useAgeWatch(): number {
  const [, render] = useReducer((count: number) => count + 1, 0);
  const [wakes, wake] = useReducer((count: number) => count + 1, 0);
  useEffect(() => watchAge(render, wake, document, window), []);
  return wakes;
}
