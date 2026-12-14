import { useCallback, useEffect, useState } from "react";

import { apiList, type Schemas, type Session } from "../api/client";
import { openUiSocket } from "../api/socket";
import { usePolled } from "../api/usePolled";
import { ConfirmDialog } from "../confirm/ConfirmDialog";
import { useConfirmedCommands } from "../confirm/command";
import type { UiError } from "../errors";
import { formatText, formatUsdt } from "../format";
import { FieldHelp } from "../help/FieldHelp";
import { orderStateHelp, positionStatusHelp, protectionHelp } from "../labels";
import { ErrorBanner } from "../ui/ErrorBanner";
import { ModeChip } from "../ui/ModeChip";
import { Empty, Running, SourceState, Truncated } from "../ui/States";
import { Time } from "../ui/Time";
import { Word, wordFor } from "../ui/Word";

type Position = Schemas["PositionOut"];
type ManualOrder = Schemas["ManualOrderOut"];

type Props = {
  session: Session;
  onUnauthorized: () => void;
};

export function Positions({ session, onUnauthorized }: Props) {
  const [openOnly, setOpenOnly] = useState(true);
  const positions = usePolled(
    useCallback(
      () => apiList<Position>(session, openOnly ? "/positions?status=OPEN" : "/positions"),
      [session, openOnly],
    ),
    onUnauthorized,
    "Не вдалося прочитати позиції",
  );
  // What a close command answered; the list keeps its own failure.
  const [error, setError] = useState<UiError | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const commands = useConfirmedCommands(session, onUnauthorized, (text) => {
    setNotice(null);
    setError(text);
  });
  const updatePositions = positions.update;

  useEffect(() => {
    let stop = false;
    const close = openUiSocket(
      session,
      ["positions"],
      (channel, data) => {
        if (channel !== "positions" || !isPosition(data)) return;
        updatePositions((listing) => ({ ...listing, items: apply(listing.items, data, openOnly) }));
      },
      () => {
        if (!stop) onUnauthorized();
      },
    );
    return () => {
      stop = true;
      close();
    };
  }, [session, onUnauthorized, openOnly, updatePositions]);

  const rows = positions.data?.items ?? [];

  // POST /positions/{id}/close: market reduceOnly. The first request has no confirm headers; the backend answers
  // CONFIRMATION_REQUIRED with CLOSE <symbol>, and the dialog sends the phrase and token in a new request.
  function close(position: Position) {
    commands.send<ManualOrder>({
      command: "close_position",
      method: "POST",
      path: `/positions/${encodeURIComponent(position.id)}/close`,
      title: `Закрити позицію ${position.symbol}`,
      helpId: "action.close_position",
      facts: [
        `Позиція: ${position.side} ${position.qty} ${position.symbol} (${position.mode})`,
        `Вхід: ${formatText(position.entry_price)} · SL: ${formatText(position.sl_price)} · TP: ${formatText(position.tp_price)}`,
        `Захист: ${position.protection_status === null ? "—" : wordFor(protectionHelp(position.protection_status), position.protection_status)}`,
      ],
      done: (order) => {
        const sl = order.sl_price === null ? "" : `, SL ${order.sl_price}`;
        const state = wordFor(orderStateHelp(order.state), order.state);
        setNotice(`Закриття ${order.symbol}: ${order.side} ${order.qty} — ${state}${sl} (${order.client_order_id})`);
        setError(null);
      },
    });
  }

  return (
    <section className="stack">
      <h2>Позиції</h2>
      <label className="check">
        <input type="checkbox" checked={openOnly} onChange={(event) => setOpenOnly(event.target.checked)} />
        Лише відкриті
      </label>
      <ErrorBanner error={error} onDismiss={() => setError(null)} />
      {notice !== null ? (
        <p className="banner banner--ok" role="status">
          {notice}
        </p>
      ) : null}
      <Running title={commands.running} />
      <SourceState data={positions.data} error={positions.error} />
      {positions.data?.truncated === true ? <Truncated what="позиції" /> : null}
      {positions.data !== null && rows.length === 0 ? (
        <Empty title={openOnly ? "Відкритих позицій немає" : "Позицій ще не було"}>
          Позиція з'являється, коли працюючий бот отримав сигнал і Risk Engine дозволив вхід. Чому входу не було,
          видно в «Журналі рішень».
        </Empty>
      ) : null}
      <div className="table-wrap" hidden={rows.length === 0}>
        <table>
          <thead>
            <tr>
              <th>
                Символ <FieldHelp id="bot.symbol" />
              </th>
              <th>
                Сторона <FieldHelp id="column.position.side" />
              </th>
              <th>
                Стан <FieldHelp id="column.position.status" />
              </th>
              <th>
                Захист <FieldHelp id="column.position.protection" />
              </th>
              <th>
                Кількість <FieldHelp id="column.position.qty" />
              </th>
              <th>
                Вхід, USDT <FieldHelp id="column.position.entry" />
              </th>
              <th>
                SL, USDT <FieldHelp id="column.position.sl" />
              </th>
              <th>
                TP, USDT <FieldHelp id="column.position.tp" />
              </th>
              <th>
                PnL <FieldHelp id="column.position.pnl" />
              </th>
              <th>
                Відкрито <FieldHelp id="column.position.opened" />
              </th>
              <th>
                Дії <FieldHelp id="action.close_position" />
              </th>
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => (
              <tr key={row.id}>
                <td>
                  {row.symbol} <ModeChip mode={row.mode} />
                </td>
                <td>{row.side}</td>
                <td>
                  <Word id={positionStatusHelp(row.status)} code={row.status} />
                </td>
                <td>
                  <Word id={protectionHelp(row.protection_status)} code={row.protection_status} />
                </td>
                <td>{row.qty}</td>
                <td>{formatText(row.entry_price)}</td>
                <td>{formatText(row.sl_price)}</td>
                <td>{formatText(row.tp_price)}</td>
                <td>{formatUsdt(row.realized_pnl)}</td>
                <td><Time ms={row.opened_at_ms} /></td>
                <td>
                  {row.status === "OPEN" ? (
                    <button
                      type="button"
                      className="button-danger"
                      disabled={commands.locked}
                      aria-label={`Закрити позицію ${row.side} ${row.symbol}`}
                      onClick={() => close(row)}
                    >
                      Закрити
                    </button>
                  ) : (
                    "—"
                  )}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {commands.prompt !== null ? (
        <ConfirmDialog prompt={commands.prompt} onClose={commands.close} onUnauthorized={onUnauthorized} />
      ) : null}
    </section>
  );
}

function isPosition(data: unknown): data is Position {
  return (
    typeof data === "object" &&
    data !== null &&
    "id" in data &&
    typeof data.id === "string" &&
    "status" in data &&
    typeof data.status === "string"
  );
}

function apply(rows: Position[], incoming: Position, openOnly: boolean): Position[] {
  const visible = !openOnly || incoming.status === "OPEN";
  const index = rows.findIndex((row) => row.id === incoming.id);
  if (!visible) {
    if (index < 0) return rows;
    return rows.filter((row) => row.id !== incoming.id);
  }
  if (index < 0) return [incoming, ...rows];
  const next = rows.slice();
  next[index] = incoming;
  return next;
}
