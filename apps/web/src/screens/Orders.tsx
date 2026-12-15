// Orders (ТЗ §16А.3, b3-ui.md section 4): read only. The trading process creates and leads orders; nothing here
// changes them. Only the newest page is read: the order history only grows, and the screen says when it is cut.
import { useCallback, useEffect, useState } from "react";

import { apiGet, type Schemas, type Session } from "../api/client";
import { openUiSocket } from "../api/socket";
import { usePolled } from "../api/usePolled";
import { formatText } from "../format";
import { FieldHelp } from "../help/FieldHelp";
import { codeHelp, ORDER_STATES, orderStateHelp } from "../labels";
import { ModeChip } from "../ui/ModeChip";
import { Empty, SourceState, Truncated } from "../ui/States";
import { Time } from "../ui/Time";
import { Word, wordFor } from "../ui/Word";

type Order = Schemas["OrderOut"];
type Page = Schemas["OrderPage"];

const PAGE_LIMIT = 200;

type Props = {
  session: Session;
  onUnauthorized: () => void;
};

export function Orders({ session, onUnauthorized }: Props) {
  const [state, setState] = useState("");
  const orders = usePolled(
    useCallback(() => apiGet<Page>(session, ordersPath(state)), [session, state]),
    onUnauthorized,
    "Не вдалося прочитати ордери",
  );
  const updateOrders = orders.update;

  useEffect(() => {
    let stop = false;
    const close = openUiSocket(
      session,
      ["orders"],
      (channel, data) => {
        if (channel !== "orders" || !isOrder(data)) return;
        updateOrders((page) => apply(page, data, state));
      },
      () => {
        if (!stop) onUnauthorized();
      },
    );
    return () => {
      stop = true;
      close();
    };
  }, [session, onUnauthorized, state, updateOrders]);

  const rows = orders.data?.items ?? [];

  return (
    <section className="stack">
      <h2>Ордери</h2>
      <p className="muted">Лише перегляд: ордери створює й веде торговий процес.</p>
      <div className="row-controls">
        <label>
          <span className="label-line">
            Стан <FieldHelp id="column.order.state" />
          </span>
          <select value={state} onChange={(event) => setState(event.target.value)}>
            <option value="">Усі</option>
            {ORDER_STATES.map((code) => (
              <option key={code} value={code}>
                {wordFor(orderStateHelp(code), code)}
              </option>
            ))}
          </select>
        </label>
      </div>
      <SourceState data={orders.data} error={orders.error} />
      {orders.data !== null && orders.data.next_cursor !== null ? (
        <Truncated what={`старіші ордери (тут ${PAGE_LIMIT} найновіших)`} />
      ) : null}
      {orders.data !== null && rows.length === 0 ? (
        <Empty title={state === "" ? "Ордерів ще не було" : "Ордерів у цьому стані немає"}>
          Ордер з'являється, коли працюючий бот отримав сигнал і Risk Engine дозволив вхід, або коли людина запустила
          тестовий вхід чи закрила позицію. Чому входу не було, видно в «Журналі рішень».
        </Empty>
      ) : null}
      <div className="table-wrap" hidden={rows.length === 0}>
        <table>
          <thead>
            <tr>
              <th>
                Створено <FieldHelp id="column.order.created" />
              </th>
              <th>
                Символ <FieldHelp id="bot.symbol" />
              </th>
              <th>
                Призначення <FieldHelp id="column.order.purpose" />
              </th>
              <th>
                Сторона <FieldHelp id="column.order.side" />
              </th>
              <th>
                Тип <FieldHelp id="column.order.type" />
              </th>
              <th>
                Стан <FieldHelp id="column.order.state" />
              </th>
              <th>
                Кількість <FieldHelp id="column.order.qty" />
              </th>
              <th>
                Виконано <FieldHelp id="column.order.filled" />
              </th>
              <th>
                Ціна, USDT <FieldHelp id="column.order.price" />
              </th>
              <th>
                SL, USDT <FieldHelp id="column.order.sl" />
              </th>
              <th>
                TP, USDT <FieldHelp id="column.order.tp" />
              </th>
              <th>
                Джерело <FieldHelp id="column.order.origin" />
              </th>
              <th>
                Відмова <FieldHelp id="column.order.reject" />
              </th>
              <th>
                clientOrderId <FieldHelp id="column.order.client_id" />
              </th>
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => (
              <tr key={row.id}>
                <td>
                  <Time ms={row.created_at_ms} />
                </td>
                <td>
                  {row.symbol} <ModeChip mode={row.mode} />
                </td>
                <td>
                  {row.reduce_only ? "Вихід" : "Вхід"}
                  {row.exit_reason !== null ? (
                    <div className="muted">
                      <Word id={codeHelp("order.exit", row.exit_reason)} code={row.exit_reason} hint={false} />
                    </div>
                  ) : null}
                </td>
                <td>
                  <Word id={codeHelp("order.side", row.side)} code={row.side} hint={false} />
                </td>
                <td>
                  <Word id={codeHelp("order.type", row.order_type)} code={row.order_type} hint={false} />
                </td>
                <td>
                  <Word id={orderStateHelp(row.state)} code={row.state} />
                </td>
                <td>{row.qty}</td>
                <td>{row.filled_qty}</td>
                <td>{formatText(row.price)}</td>
                <td>{formatText(row.sl_price)}</td>
                <td>{formatText(row.tp_price)}</td>
                <td>
                  <Word id={codeHelp("order.origin", row.origin)} code={row.origin} />
                </td>
                <td>
                  {row.reject_code === null && row.reject_reason === null ? (
                    "—"
                  ) : (
                    <span title={row.reject_code === null ? undefined : `Код біржі: ${row.reject_code}`}>
                      {row.reject_reason ?? row.reject_code}
                    </span>
                  )}
                </td>
                <td>
                  <code>{formatText(row.client_order_id)}</code>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}

function ordersPath(state: string): string {
  const params = new URLSearchParams({ limit: String(PAGE_LIMIT) });
  if (state !== "") params.set("state", state);
  return `/orders?${params.toString()}`;
}

function isOrder(data: unknown): data is Order {
  return (
    typeof data === "object" &&
    data !== null &&
    "id" in data &&
    typeof data.id === "string" &&
    "state" in data &&
    typeof data.state === "string" &&
    "created_at_ms" in data &&
    typeof data.created_at_ms === "number" &&
    "updated_at_ms" in data &&
    typeof data.updated_at_ms === "number"
  );
}

// A socket event carries one changed order. It must not overwrite a newer row, and an old order outside the
// shown page must not appear among the newest.
function apply(page: Page, incoming: Order, state: string): Page {
  const known = page.items.find((row) => row.id === incoming.id);
  if (known !== undefined && known.updated_at_ms > incoming.updated_at_ms) return page;
  const rest = page.items.filter((row) => row.id !== incoming.id);
  if (state !== "" && incoming.state !== state) return { ...page, items: rest };
  if (known !== undefined) {
    return { ...page, items: page.items.map((row) => (row.id === incoming.id ? incoming : row)) };
  }
  const oldest = rest[rest.length - 1];
  if (page.next_cursor !== null && oldest !== undefined && incoming.created_at_ms < oldest.created_at_ms) return page;
  const items = [...rest, incoming].sort((left, right) => right.created_at_ms - left.created_at_ms);
  return { ...page, items };
}
