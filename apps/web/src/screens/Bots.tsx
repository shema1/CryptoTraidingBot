// Bot commands (T6.12): create, start, pause, resume, stop, pending model, rollback, [Test Long]/[Test Short].
// Every rule lives in the backend (app/trading/bot_control.py): buttons only hide what the row already rules out,
// and a refusal comes back as text. Live start and model changes open the phrase dialog only after the backend
// answers CONFIRMATION_REQUIRED to a first request without confirm headers.
import { useCallback, useEffect, useState } from "react";

import { apiGet, apiList, type Schemas, type Session } from "../api/client";
import { openUiSocket } from "../api/socket";
import { usePolled } from "../api/usePolled";
import { ConfirmDialog } from "../confirm/ConfirmDialog";
import { useConfirmedCommands } from "../confirm/command";
import type { UiError } from "../errors";
import { formatText } from "../format";
import { FieldHelp } from "../help/FieldHelp";
import { botStatusHelp, modelStatusHelp, orderStateHelp, pauseHelp, positionStatusHelp } from "../labels";
import { useShell } from "../shell/context";
import { ErrorBanner } from "../ui/ErrorBanner";
import { MechanicalChip } from "../ui/MechanicalChip";
import { ModeChip } from "../ui/ModeChip";
import { Empty, Running, SourceState, Truncated } from "../ui/States";
import { Time } from "../ui/Time";
import { Word, wordFor } from "../ui/Word";
import { botActionRequest, botButtonsDisabled, botRowStale, type BotAction } from "./botControls";

type Bot = Schemas["BotOut"];
type BotCard = Schemas["BotCard"];
type Account = Schemas["AccountListItem"];
type Model = Schemas["ModelOut"];
type BotCreate = Schemas["BotCreate"];
type PendingBody = Schemas["PendingModelRequest"];
type ManualOrder = Schemas["ManualOrderOut"];
// sl_pct is left out on purpose: the backend applies its own default stop distance.
type TestBody = Pick<Schemas["ManualTestIn"], "side">;
type TestSide = "LONG" | "SHORT";

// The only value the schema allows (`BotCreate.timeframe` is a constant).
const TIMEFRAME: BotCreate["timeframe"] = "1h";
const MAX_HOLD = /^[1-9]\d*$/u;
// Accounts and models change rarely; they are still re-read so that a failed first answer is retried.
const SLOW_POLL_MS = 30_000;

type Draft = {
  accountId: string;
  modelVersion: string;
  symbol: string;
  maxHoldBars: string;
};

type Props = {
  session: Session;
  onUnauthorized: () => void;
};

export function Bots({ session, onUnauthorized }: Props) {
  const botList = usePolled(
    useCallback(() => apiList<Bot>(session, "/bots"), [session]),
    onUnauthorized,
    "Не вдалося прочитати ботів",
  );
  const accountList = usePolled(
    useCallback(() => apiList<Account>(session, "/system/accounts"), [session]),
    onUnauthorized,
    "Не вдалося прочитати акаунти",
    { intervalMs: SLOW_POLL_MS },
  );
  const modelList = usePolled(
    useCallback(() => apiList<Model>(session, "/models"), [session]),
    onUnauthorized,
    "Не вдалося прочитати моделі",
    { intervalMs: SLOW_POLL_MS },
  );
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [cardTick, setCardTick] = useState(0);
  const cardSource = usePolled(
    useCallback(
      () =>
        selectedId === null
          ? Promise.resolve(null)
          : apiGet<BotCard>(session, `/bots/${encodeURIComponent(selectedId)}`),
      [session, selectedId],
    ),
    onUnauthorized,
    "Не вдалося прочитати картку бота",
    { tick: cardTick },
  );
  const [draft, setDraft] = useState<Draft>({ accountId: "", modelVersion: "", symbol: "", maxHoldBars: "" });
  const [pendingTarget, setPendingTarget] = useState("");
  // What a command (or the form check) answered; the lists keep their own failures.
  const [error, setError] = useState<UiError | null>(null);
  const { allowed, link } = useShell();
  const [notice, setNotice] = useState<string | null>(null);
  const commands = useConfirmedCommands(session, onUnauthorized, (text) => {
    setNotice(null);
    setError(text);
  });
  const updateBots = botList.update;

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

  const bots = botList.data?.items ?? [];
  const accounts = accountList.data?.items ?? [];
  const models = modelList.data?.items ?? [];
  const card = cardSource.data;

  function select(id: string) {
    if (id !== selectedId) setPendingTarget("");
    setSelectedId(id);
  }

  function applyBot(next: Bot, text: string) {
    updateBots((listing) => ({ ...listing, items: merge(listing.items, next) }));
    setCardTick((value) => value + 1);
    setNotice(text);
    setError(null);
  }

  function applyOrder(order: ManualOrder, text: string) {
    setCardTick((value) => value + 1);
    setNotice(`${text}: ${orderText(order)}`);
    setError(null);
  }

  function create() {
    if (draft.accountId === "" || draft.modelVersion === "" || draft.symbol.trim() === "") {
      setNotice(null);
      setError("Оберіть акаунт і модель та вкажіть символ");
      return;
    }
    const raw = draft.maxHoldBars.trim();
    if (raw !== "" && !MAX_HOLD.test(raw)) {
      setNotice(null);
      setError("«Тримати не довше, барів» — ціле число від 1 або порожньо");
      return;
    }
    const body: BotCreate = {
      account_id: draft.accountId,
      model_version: draft.modelVersion,
      symbol: draft.symbol.trim(),
      timeframe: TIMEFRAME,
      max_hold_bars: raw === "" ? null : Number(raw),
    };
    commands.send<Bot>({
      command: "create_bot",
      method: "POST",
      path: "/bots",
      body,
      title: `Створити бота ${body.symbol}`,
      helpId: "action.create_bot",
      done: (bot) => {
        applyBot(bot, `Бота створено: ${bot.symbol} (${bot.mode}), ${statusWord(bot)}`);
        select(bot.id);
      },
    });
  }

  const selectedRow = bots.find((row) => row.id === selectedId) ?? null;
  // The card carries the freshest row; the list fills in until it loads.
  const bot: Bot | null = card !== null && card.id === selectedId ? card : selectedRow;
  const draftAccount = accounts.find((row) => row.id === draft.accountId) ?? null;
  const accountName = (id: string) => accounts.find((row) => row.id === id)?.name ?? id;
  const locked = commands.locked;

  function botCommand(target: Bot, action: BotAction, label: string, helpId: string) {
    commands.send<Bot>({
      ...botActionRequest(target.id, action),
      title: `${label}: ${target.symbol} (${target.mode})`,
      // Display only: the dialog opens when the backend asks, whatever the mode.
      helpId: action === "start" && target.mode === "live" ? "action.start_live" : helpId,
      facts: botFacts(target, card, accountName(target.account_id)),
      done: (next) => applyBot(next, `${next.symbol}: ${label.toLowerCase()} — ${statusWord(next)}`),
    });
  }

  function swap(target: Bot) {
    if (pendingTarget === "") {
      setNotice(null);
      setError("Оберіть модель для pending");
      return;
    }
    const body: PendingBody = { model_version: pendingTarget };
    commands.send<Bot>({
      command: "swap_model",
      method: "PUT",
      path: `/bots/${encodeURIComponent(target.id)}/pending-model`,
      body,
      title: `Призначити модель ${pendingTarget}: ${target.symbol}`,
      helpId: "action.swap_model",
      facts: [
        ...botFacts(target, card, accountName(target.account_id)),
        `Перехід: ${formatText(target.model_version)} → ${pendingTarget}`,
      ],
      done: (next) => applyBot(next, `${next.symbol}: pending ${formatText(next.pending_model_version)}`),
    });
  }

  function rollback(target: Bot) {
    commands.send<Bot>({
      command: "rollback_model",
      method: "POST",
      path: `/bots/${encodeURIComponent(target.id)}/pending-model/rollback`,
      title: `Відкотити модель: ${target.symbol}`,
      helpId: "action.rollback_model",
      facts: [
        ...botFacts(target, card, accountName(target.account_id)),
        `Перехід: ${formatText(target.model_version)} → ${formatText(target.previous_model_version)}`,
      ],
      done: (next) => applyBot(next, `${next.symbol}: pending ${formatText(next.pending_model_version)}`),
    });
  }

  function clearPending(target: Bot) {
    commands.send<Bot>({
      command: "clear_pending",
      method: "DELETE",
      path: `/bots/${encodeURIComponent(target.id)}/pending-model`,
      title: `Скасувати pending: ${target.symbol}`,
      helpId: "action.clear_pending",
      done: (next) => applyBot(next, `${next.symbol}: pending скасовано`),
    });
  }

  function testEntry(target: Bot, side: TestSide) {
    const body: TestBody = { side };
    commands.send<ManualOrder>({
      command: "test_entry",
      method: "POST",
      path: `/bots/${encodeURIComponent(target.id)}/test`,
      body,
      title: `[Test ${side === "LONG" ? "Long" : "Short"}]: ${target.symbol}`,
      helpId: "action.test_entry",
      facts: botFacts(target, card, accountName(target.account_id)),
      done: (order) => applyOrder(order, `Тестовий вхід ${target.symbol}`),
    });
  }

  const botStale = botRowStale({
    fromCard: bot === card,
    cardError: cardSource.error,
    listError: botList.error,
    health: link.health,
  });
  const disabled = bot === null ? null : botButtonsDisabled(bot, { locked, stale: botStale, allowed });

  return (
    <div className="stack">
      <ErrorBanner error={error} onDismiss={() => setError(null)} />
      {notice !== null ? (
        <p className="banner banner--ok" role="status">
          {notice}
        </p>
      ) : null}
      <Running title={commands.running} />

      {accountList.error !== null ? <SourceState data={accountList.data} error={accountList.error} /> : null}
      {modelList.error !== null ? <SourceState data={modelList.data} error={modelList.error} /> : null}
      {accountList.data?.truncated === true ? <Truncated what="акаунти" /> : null}
      {modelList.data?.truncated === true ? <Truncated what="моделі" /> : null}

      <section className="card">
        <h2>
          Новий бот <FieldHelp id="action.create_bot" />
        </h2>
        <div className="row-controls">
          <label>
            <span className="label-line">
              Акаунт <FieldHelp id="bot.account" />
            </span>
            <select
              value={draft.accountId}
              onChange={(event) => setDraft({ ...draft, accountId: event.target.value })}
            >
              <option value="">—</option>
              {accounts.map((row) => (
                <option key={row.id} value={row.id}>
                  {row.name} · {row.mode}
                  {row.this_host ? "" : " · інший комп'ютер"}
                </option>
              ))}
            </select>
          </label>
          <p>
            <span className="label-line">
              Режим <FieldHelp id="bot.mode" />
            </span>
            {draftAccount === null ? "—" : <ModeChip mode={draftAccount.mode} />}
          </p>
          <label>
            <span className="label-line">
              Модель <FieldHelp id="bot.model" />
            </span>
            <select
              value={draft.modelVersion}
              onChange={(event) => {
                const model = models.find((row) => row.model_version === event.target.value);
                setDraft({ ...draft, modelVersion: event.target.value, symbol: model?.trade_symbol ?? draft.symbol });
              }}
            >
              <option value="">—</option>
              {models.map((row) => (
                <option key={row.model_version} value={row.model_version}>
                  {row.model_version} · {row.trade_symbol} · {row.timeframe} · {modelWord(row)}
                </option>
              ))}
            </select>
          </label>
          <label>
            <span className="label-line">
              Символ <FieldHelp id="bot.symbol" />
            </span>
            <input
              value={draft.symbol}
              spellCheck={false}
              onChange={(event) => setDraft({ ...draft, symbol: event.target.value })}
            />
          </label>
          <label>
            <span className="label-line">
              ТФ <FieldHelp id="bot.timeframe" />
            </span>
            <select value={TIMEFRAME} disabled>
              <option value={TIMEFRAME}>{TIMEFRAME}</option>
            </select>
          </label>
          <label>
            <span className="label-line">
              Тримати не довше, барів <FieldHelp id="bot.max_hold_bars" />
            </span>
            <input
              inputMode="numeric"
              placeholder="горизонт моделі"
              value={draft.maxHoldBars}
              onChange={(event) => setDraft({ ...draft, maxHoldBars: event.target.value })}
            />
          </label>
          <button type="button" disabled={locked} onClick={create}>
            Створити
          </button>
        </div>
        {accountList.data !== null && accounts.length === 0 ? (
          <p className="muted">
            Акаунтів ще немає. Акаунт біржі поки створюється лише запитом до API: docs/runbooks/getting-started.md,
            розділ 2.
          </p>
        ) : null}
        {modelList.data !== null && models.length === 0 ? (
          <p className="muted">Моделей ще немає: вони з'являються після досліджень у «ML Studio».</p>
        ) : null}
      </section>

      <section>
        <h2>Боти</h2>
        <SourceState data={botList.data} error={botList.error} />
        {botList.data?.truncated === true ? <Truncated what="ботів" /> : null}
        {botList.data !== null && bots.length === 0 ? (
          <Empty title="Ботів ще немає">Заповніть «Новий бот» вище: акаунт, модель і символ.</Empty>
        ) : null}
        <div className="table-wrap" hidden={bots.length === 0}>
          <table>
            <thead>
              <tr>
                <th>
                  Символ <FieldHelp id="bot.symbol" />
                </th>
                <th>
                  Акаунт <FieldHelp id="column.bot.account" />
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
                  Pending <FieldHelp id="column.bot.pending_model" />
                </th>
                <th>
                  Оновлено <FieldHelp id="column.bot.updated" />
                </th>
              </tr>
            </thead>
            <tbody>
              {bots.map((row) => (
                <tr key={row.id}>
                  <td>
                    <button type="button" onClick={() => select(row.id)} aria-label={`Відкрити бота ${row.symbol}`}>
                      {row.symbol}
                    </button>
                  </td>
                  <td>{accountName(row.account_id)}</td>
                  <td>
                    <ModeChip mode={row.mode} />
                  </td>
                  <td>
                    <Word id={botStatusHelp(row.status)} code={row.status} />
                  </td>
                  <td>
                    {row.pause_reasons.length === 0
                      ? "—"
                      : row.pause_reasons.map((reason) => (
                          <span key={reason} className="chip">
                            <Word id={pauseHelp(reason)} code={reason} />
                          </span>
                        ))}
                  </td>
                  <td>
                    {formatText(row.model_version)} <MechanicalChip show={row.mechanical} />
                  </td>
                  <td>
                    {formatText(row.pending_model_version)} <MechanicalChip show={row.pending_mechanical} />
                  </td>
                  <td><Time ms={row.updated_at_ms} /></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      {bot !== null && disabled !== null ? (
        <section className="card">
          <h2>
            {bot.symbol} <ModeChip mode={bot.mode} /> <Word id={botStatusHelp(bot.status)} code={bot.status} />
          </h2>
          <SourceState data={card} error={cardSource.error} />
          <ul>
            <li>
              Акаунт <FieldHelp id="column.bot.account" />:{" "}
              {card !== null && card.id === bot.id ? card.account_name : accountName(bot.account_id)}
            </li>
            <li>
              Модель <FieldHelp id="bot.model" />: {formatText(bot.model_version)}{" "}
              <MechanicalChip show={bot.mechanical} />
            </li>
            <li>
              Pending <FieldHelp id="column.bot.pending_model" />: {formatText(bot.pending_model_version)}{" "}
              <MechanicalChip show={bot.pending_mechanical} />
            </li>
            <li>
              Попередня <FieldHelp id="column.bot.previous_model" />: {formatText(bot.previous_model_version)}
            </li>
            <li>
              Тримати не довше, барів <FieldHelp id="bot.max_hold_bars" />:{" "}
              {bot.max_hold_bars === null ? "горизонт моделі" : bot.max_hold_bars}
            </li>
            <li>
              Позиція <FieldHelp id="column.bot.open_position" />:{" "}
              {card === null || card.id !== bot.id ? "…" : positionText(card.open_position)}
            </li>
            <li>
              Активні ордери <FieldHelp id="column.bot.active_orders" />:{" "}
              {card === null || card.id !== bot.id ? "…" : card.active_orders}
            </li>
          </ul>

          <h3>Керування</h3>
          <div className="row-controls">
            <button
              type="button"
              disabled={disabled.start}
              onClick={() => botCommand(bot, "start", "Старт", "action.start_bot")}
            >
              Старт
            </button>
            <FieldHelp id="action.start_bot" />
            <button
              type="button"
              disabled={disabled.pause}
              onClick={() => botCommand(bot, "pause", "Пауза", "action.pause_bot")}
            >
              Пауза
            </button>
            <FieldHelp id="action.pause_bot" />
            <button
              type="button"
              disabled={disabled.resume}
              onClick={() => botCommand(bot, "resume", "Продовжити", "action.resume_bot")}
            >
              Продовжити
            </button>
            <FieldHelp id="action.resume_bot" />
            <button
              type="button"
              disabled={disabled.stop}
              onClick={() => botCommand(bot, "stop", "Зупинити", "action.stop_bot")}
            >
              Зупинити
            </button>
            <FieldHelp id="action.stop_bot" />
          </div>

          <h3>Модель</h3>
          <div className="row-controls">
            <label>
              <span className="label-line">
                Нова модель <FieldHelp id="bot.model" />
              </span>
              <select value={pendingTarget} onChange={(event) => setPendingTarget(event.target.value)}>
                <option value="">—</option>
                {models.map((row) => (
                  <option key={row.model_version} value={row.model_version}>
                    {row.model_version} · {row.trade_symbol} · {modelWord(row)}
                  </option>
                ))}
              </select>
            </label>
            <ModelStatus models={models} version={pendingTarget} />
            <button
              type="button"
              disabled={locked || !allowed("swap_model") || bot.status === "STOPPED" || pendingTarget === ""}
              onClick={() => swap(bot)}
            >
              Призначити pending
            </button>
            <FieldHelp id="action.swap_model" />
            <button
              type="button"
              disabled={locked || bot.pending_model_version === null}
              onClick={() => clearPending(bot)}
            >
              Скасувати pending
            </button>
            <FieldHelp id="action.clear_pending" />
            <button
              type="button"
              disabled={locked || !allowed("rollback_model") || bot.status === "STOPPED" || bot.previous_model_version === null}
              onClick={() => rollback(bot)}
            >
              Відкотити до {formatText(bot.previous_model_version)}
            </button>
            <FieldHelp id="action.rollback_model" />
          </div>

          <h3>Тестовий вхід</h3>
          {bot.mode === "live" ? (
            <p className="muted">
              Тестовий вхід — лише Demo і Testnet. <FieldHelp id="action.test_entry" />
            </p>
          ) : (
            <div className="row-controls">
              <button
                type="button"
                disabled={locked || !allowed("test_entry") || bot.status !== "RUNNING"}
                onClick={() => testEntry(bot, "LONG")}
              >
                [Test Long]
              </button>
              <button
                type="button"
                disabled={locked || !allowed("test_entry") || bot.status !== "RUNNING"}
                onClick={() => testEntry(bot, "SHORT")}
              >
                [Test Short]
              </button>
              <FieldHelp id="action.test_entry" />
            </div>
          )}
        </section>
      ) : bots.length > 0 ? (
        <p className="muted">Оберіть бота в таблиці, щоб керувати ним.</p>
      ) : null}

      {commands.prompt !== null ? (
        <ConfirmDialog prompt={commands.prompt} onClose={commands.close} onUnauthorized={onUnauthorized} />
      ) : null}
    </div>
  );
}

function ModelStatus({ models, version }: { models: readonly Model[]; version: string }) {
  const model = models.find((row) => row.model_version === version);
  if (model === undefined) return null;
  return (
    <span className="chip">
      <Word id={modelStatusHelp(model.status)} code={model.status} />
    </span>
  );
}

function statusWord(bot: Bot): string {
  return wordFor(botStatusHelp(bot.status), bot.status);
}

function modelWord(model: Model): string {
  return wordFor(modelStatusHelp(model.status), model.status);
}

// Lines for the dialog: values the API already returned, no arithmetic.
function botFacts(bot: Bot, card: BotCard | null, account: string): string[] {
  const facts = [`Акаунт: ${account} (${bot.mode})`, `Символ: ${bot.symbol} ${bot.timeframe}`, `Модель: ${formatText(bot.model_version)}`];
  if (bot.mechanical) facts.push("Механічний бот: перевірка механіки, не модель");
  if (card !== null && card.id === bot.id) facts.push(`Позиція: ${positionText(card.open_position)}`);
  return facts;
}

function positionText(position: BotCard["open_position"]): string {
  if (position === null) return "немає";
  return `${position.side} ${position.qty} · ${wordFor(positionStatusHelp(position.status), position.status)}`;
}

function orderText(order: ManualOrder): string {
  const sl = order.sl_price === null ? "" : `, SL ${order.sl_price}`;
  const state = wordFor(orderStateHelp(order.state), order.state);
  return `${order.side} ${order.qty} ${order.symbol} — ${state}${sl} (${order.client_order_id})`;
}

function isBot(data: unknown): data is Bot {
  return (
    typeof data === "object" &&
    data !== null &&
    "id" in data &&
    typeof data.id === "string" &&
    "status" in data &&
    typeof data.status === "string" &&
    "symbol" in data &&
    typeof data.symbol === "string"
  );
}

function merge(rows: Bot[], incoming: Bot): Bot[] {
  const index = rows.findIndex((row) => row.id === incoming.id);
  if (index < 0) return [incoming, ...rows];
  const next = rows.slice();
  next[index] = incoming;
  return next;
}
