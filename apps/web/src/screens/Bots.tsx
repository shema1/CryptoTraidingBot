// Bot commands (T6.12): create, start, pause, resume, stop, pending model, rollback, [Test Long]/[Test Short].
// Every rule lives in the backend (app/trading/bot_control.py): buttons only hide what the row already rules out,
// and a refusal comes back as text. Live start and model changes open the phrase dialog only after the backend
// answers CONFIRMATION_REQUIRED to a first request without confirm headers.
import { useEffect, useState } from "react";

import { ApiCallError, apiGet, apiList, type Schemas, type Session } from "../api/client";
import { openUiSocket } from "../api/socket";
import { ConfirmDialog } from "../confirm/ConfirmDialog";
import { useConfirmedCommands } from "../confirm/command";
import { asError, type UiError } from "../errors";
import { formatText } from "../format";
import { FieldHelp } from "../help/FieldHelp";
import { botStatusHelp, modelStatusHelp, pauseHelp } from "../labels";
import { useShell } from "../shell/context";
import { ErrorBanner } from "../ui/ErrorBanner";
import { ModeChip } from "../ui/ModeChip";
import { Truncated } from "../ui/States";
import { Time } from "../ui/Time";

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
  const [bots, setBots] = useState<Bot[]>([]);
  const [accounts, setAccounts] = useState<Account[]>([]);
  const [models, setModels] = useState<Model[]>([]);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [card, setCard] = useState<BotCard | null>(null);
  const [cardTick, setCardTick] = useState(0);
  const [draft, setDraft] = useState<Draft>({ accountId: "", modelVersion: "", symbol: "", maxHoldBars: "" });
  const [pendingTarget, setPendingTarget] = useState("");
  const [error, setError] = useState<UiError | null>(null);
  // Lists the server did not give in full (more pages than the client reads).
  const [partial, setPartial] = useState({ bots: false, accounts: false, models: false });
  const { allowed } = useShell();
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
      setError(asError(caught, "Не вдалося прочитати ботів"));
    };
    const load = () => {
      void apiList<Bot>(session, "/bots")
        .then((listing) => {
          if (stop) return;
          setBots(listing.items);
          setPartial((current) => ({ ...current, bots: listing.truncated }));
        })
        .catch(fail);
    };
    load();
    void apiList<Account>(session, "/system/accounts")
      .then((listing) => {
        if (stop) return;
        setAccounts(listing.items);
        setPartial((current) => ({ ...current, accounts: listing.truncated }));
      })
      .catch(fail);
    void apiList<Model>(session, "/models")
      .then((listing) => {
        if (stop) return;
        setModels(listing.items);
        setPartial((current) => ({ ...current, models: listing.truncated }));
      })
      .catch(fail);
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

  useEffect(() => {
    if (selectedId === null) {
      setCard(null);
      return;
    }
    let stop = false;
    const load = () => {
      void apiGet<BotCard>(session, `/bots/${encodeURIComponent(selectedId)}`)
        .then((body) => {
          if (!stop) setCard(body);
        })
        .catch((caught: unknown) => {
          if (stop) return;
          if (caught instanceof ApiCallError && caught.status === 401) {
            onUnauthorized();
            return;
          }
          setError(asError(caught, "Не вдалося прочитати картку бота"));
        });
    };
    load();
    const timer = window.setInterval(load, 5000);
    return () => {
      stop = true;
      window.clearInterval(timer);
    };
  }, [session, onUnauthorized, selectedId, cardTick]);

  function select(id: string) {
    if (id !== selectedId) {
      setCard(null);
      setPendingTarget("");
    }
    setSelectedId(id);
  }

  function applyBot(next: Bot, text: string) {
    setBots((rows) => merge(rows, next));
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
      setError("max_hold_bars — ціле число від 1 або порожньо");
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
        applyBot(bot, `Бота створено: ${bot.symbol} (${bot.mode}), ${bot.status}`);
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

  function botCommand(target: Bot, action: "start" | "pause" | "resume" | "stop", label: string, helpId: string) {
    const path = `/bots/${encodeURIComponent(target.id)}/${action}`;
    commands.send<Bot>({
      command: `${action}_bot`,
      method: "POST",
      path,
      title: `${label}: ${target.symbol} (${target.mode})`,
      // Display only: the dialog opens when the backend asks, whatever the mode.
      helpId: action === "start" && target.mode === "live" ? "action.start_live" : helpId,
      facts: botFacts(target, card, accountName(target.account_id)),
      done: (next) => applyBot(next, `${next.symbol}: ${label.toLowerCase()} — ${next.status}`),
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

  return (
    <div className="stack">
      <ErrorBanner error={error} />
      {notice !== null ? (
        <p className="banner banner--ok" role="status">
          {notice}
        </p>
      ) : null}

      {partial.accounts ? <Truncated what="акаунти" /> : null}
      {partial.models ? <Truncated what="моделі" /> : null}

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
                  {row.model_version} · {row.trade_symbol} · {row.timeframe} · {row.status}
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
              max_hold_bars <FieldHelp id="bot.max_hold_bars" />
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
      </section>

      <section>
        <h2>Боти</h2>
        {partial.bots ? <Truncated what="ботів" /> : null}
        {bots.length === 0 ? <p className="muted">Ботів немає.</p> : null}
        <div className="table-wrap">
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
                  Статус <FieldHelp id="column.bot.status" />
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
                    {row.status} <Hint id={botStatusHelp(row.status)} />
                  </td>
                  <td>
                    {row.pause_reasons.length === 0
                      ? "—"
                      : row.pause_reasons.map((reason) => (
                          <span key={reason} className="chip">
                            {reason} <Hint id={pauseHelp(reason)} />
                          </span>
                        ))}
                  </td>
                  <td>{formatText(row.model_version)}</td>
                  <td>{formatText(row.pending_model_version)}</td>
                  <td><Time ms={row.updated_at_ms} /></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      {bot !== null ? (
        <section className="card">
          <h2>
            {bot.symbol} <ModeChip mode={bot.mode} /> {bot.status} <Hint id={botStatusHelp(bot.status)} />
          </h2>
          <ul>
            <li>
              Акаунт <FieldHelp id="column.bot.account" />:{" "}
              {card !== null && card.id === bot.id ? card.account_name : accountName(bot.account_id)}
            </li>
            <li>
              Модель <FieldHelp id="bot.model" />: {formatText(bot.model_version)}
            </li>
            <li>
              Pending <FieldHelp id="column.bot.pending_model" />: {formatText(bot.pending_model_version)}
            </li>
            <li>
              Попередня <FieldHelp id="column.bot.previous_model" />: {formatText(bot.previous_model_version)}
            </li>
            <li>
              max_hold_bars <FieldHelp id="bot.max_hold_bars" />:{" "}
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
              disabled={locked || !allowed("start_bot") || bot.status !== "STOPPED" || bot.model_version === null}
              onClick={() => botCommand(bot, "start", "Старт", "action.start_bot")}
            >
              Старт
            </button>
            <FieldHelp id="action.start_bot" />
            <button
              type="button"
              disabled={locked || bot.status === "STOPPED" || bot.pause_reasons.includes("MANUAL")}
              onClick={() => botCommand(bot, "pause", "Пауза", "action.pause_bot")}
            >
              Пауза
            </button>
            <FieldHelp id="action.pause_bot" />
            <button
              type="button"
              disabled={locked || !allowed("resume_bot") || !bot.pause_reasons.includes("MANUAL")}
              onClick={() => botCommand(bot, "resume", "Продовжити", "action.resume_bot")}
            >
              Продовжити
            </button>
            <FieldHelp id="action.resume_bot" />
            <button
              type="button"
              disabled={locked || bot.status === "STOPPED"}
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
                    {row.model_version} · {row.trade_symbol} · {row.status}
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
      ) : (
        <p className="muted">Оберіть бота в таблиці, щоб керувати ним.</p>
      )}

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
      {model.status} <Hint id={modelStatusHelp(model.status)} />
    </span>
  );
}

function Hint({ id }: { id: string | undefined }) {
  if (id === undefined) return null;
  return <FieldHelp id={id} />;
}

// Lines for the dialog: values the API already returned, no arithmetic.
function botFacts(bot: Bot, card: BotCard | null, account: string): string[] {
  const facts = [`Акаунт: ${account} (${bot.mode})`, `Символ: ${bot.symbol} ${bot.timeframe}`, `Модель: ${formatText(bot.model_version)}`];
  if (card !== null && card.id === bot.id) facts.push(`Позиція: ${positionText(card.open_position)}`);
  return facts;
}

function positionText(position: BotCard["open_position"]): string {
  if (position === null) return "немає";
  return `${position.side} ${position.qty} · ${position.status}`;
}

function orderText(order: ManualOrder): string {
  const sl = order.sl_price === null ? "" : `, SL ${order.sl_price}`;
  return `${order.side} ${order.qty} ${order.symbol} — ${order.state}${sl} (${order.client_order_id})`;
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
