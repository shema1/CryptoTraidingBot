import { useEffect, useState } from "react";

import { ApiCallError, apiList, type Schemas, type Session } from "../api/client";
import { openUiSocket } from "../api/socket";
import { ConfirmDialog } from "../confirm/ConfirmDialog";
import { useConfirmedCommands } from "../confirm/command";
import { asError, type UiError } from "../errors";
import { formatText } from "../format";
import { FieldHelp } from "../help/FieldHelp";
import { positionStatusHelp, protectionHelp } from "../labels";
import { ErrorBanner } from "../ui/ErrorBanner";
import { ModeChip } from "../ui/ModeChip";
import { Truncated } from "../ui/States";
import { Time } from "../ui/Time";

type Position = Schemas["PositionOut"];
type ManualOrder = Schemas["ManualOrderOut"];

type Props = {
  session: Session;
  onUnauthorized: () => void;
};

export function Positions({ session, onUnauthorized }: Props) {
  const [rows, setRows] = useState<Position[]>([]);
  const [openOnly, setOpenOnly] = useState(true);
  const [error, setError] = useState<UiError | null>(null);
  const [partial, setPartial] = useState(false);
  const [notice, setNotice] = useState<string | null>(null);
  const commands = useConfirmedCommands(session, onUnauthorized, (text) => {
    setNotice(null);
    setError(text);
  });

  useEffect(() => {
    let stop = false;
    const path = openOnly ? "/positions?status=OPEN" : "/positions";
    const load = () => {
      void apiList<Position>(session, path)
        .then((listing) => {
          if (!stop) {
            setRows(listing.items);
            setPartial(listing.truncated);
            setError(null);
          }
        })
        .catch((caught: unknown) => {
          if (stop) return;
          if (caught instanceof ApiCallError && caught.status === 401) {
            onUnauthorized();
            return;
          }
          setError(asError(caught, "Не вдалося прочитати позиції"));
        });
    };
    load();
    const timer = window.setInterval(load, 5000);
    const close = openUiSocket(
      session,
      ["positions"],
      (channel, data) => {
        if (channel !== "positions" || !isPosition(data)) return;
        setRows((current) => apply(current, data, openOnly));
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
  }, [session, onUnauthorized, openOnly]);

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
        `Захист: ${formatText(position.protection_status)}`,
      ],
      done: (order) => {
        const sl = order.sl_price === null ? "" : `, SL ${order.sl_price}`;
        setNotice(
          `Закриття ${order.symbol}: ${order.side} ${order.qty} — ${order.state}${sl} (${order.client_order_id})`,
        );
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
      <ErrorBanner error={error} />
      {notice !== null ? (
        <p className="banner banner--ok" role="status">
          {notice}
        </p>
      ) : null}
      {partial ? <Truncated what="позиції" /> : null}
      {rows.length === 0 ? <p className="muted">Позицій немає.</p> : null}
      <div className="table-wrap">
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
                Статус <FieldHelp id="column.position.status" />
              </th>
              <th>
                Захист <FieldHelp id="column.position.protection" />
              </th>
              <th>
                Кількість <FieldHelp id="column.position.qty" />
              </th>
              <th>
                Вхід <FieldHelp id="column.position.entry" />
              </th>
              <th>
                SL <FieldHelp id="column.position.sl" />
              </th>
              <th>
                TP <FieldHelp id="column.position.tp" />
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
                  {row.status} <Hint id={positionStatusHelp(row.status)} />
                </td>
                <td>
                  {formatText(row.protection_status)} <Hint id={protectionHelp(row.protection_status)} />
                </td>
                <td>{row.qty}</td>
                <td>{formatText(row.entry_price)}</td>
                <td>{formatText(row.sl_price)}</td>
                <td>{formatText(row.tp_price)}</td>
                <td>{formatText(row.realized_pnl)}</td>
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

function Hint({ id }: { id: string | undefined }) {
  if (id === undefined) return null;
  return <FieldHelp id={id} />;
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
