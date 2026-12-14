import { useEffect, useRef, useState } from "react";

import { ApiCallError, apiGet, apiList, type Schemas, type Session } from "../api/client";
import { asError, type UiError } from "../errors";
import { formatText } from "../format";
import { FieldHelp } from "../help/FieldHelp";
import { ErrorBanner } from "../ui/ErrorBanner";
import { Truncated } from "../ui/States";
import { Time } from "../ui/Time";

type Decision = Schemas["DecisionOut"];
type Bot = Schemas["BotOut"];

type Props = {
  session: Session;
  onUnauthorized: () => void;
};

export function Decisions({ session, onUnauthorized }: Props) {
  const [bots, setBots] = useState<Bot[]>([]);
  const [botId, setBotId] = useState("");
  const [rows, setRows] = useState<Decision[]>([]);
  const [cursor, setCursor] = useState<string | null>(null);
  const [error, setError] = useState<UiError | null>(null);
  const [botsPartial, setBotsPartial] = useState(false);
  const expanded = useRef(false);

  useEffect(() => {
    let stop = false;
    void apiList<Bot>(session, "/bots")
      .then((listing) => {
        if (stop) return;
        setBots(listing.items);
        setBotsPartial(listing.truncated);
      })
      .catch((caught: unknown) => {
        if (stop) return;
        if (caught instanceof ApiCallError && caught.status === 401) onUnauthorized();
      });
    return () => {
      stop = true;
    };
  }, [session, onUnauthorized]);

  useEffect(() => {
    let stop = false;
    expanded.current = false;
    const path = botId === "" ? "/decisions?limit=50" : `/decisions?limit=50&bot_id=${encodeURIComponent(botId)}`;
    const load = () => {
      if (expanded.current) return;
      void apiGet<Schemas["DecisionPage"]>(session, path)
        .then((page) => {
          if (stop) return;
          setRows(page.items);
          setCursor(page.next_cursor);
          setError(null);
        })
        .catch((caught: unknown) => {
          if (stop) return;
          if (caught instanceof ApiCallError && caught.status === 401) {
            onUnauthorized();
            return;
          }
          setError(asError(caught, "Не вдалося прочитати журнал"));
        });
    };
    load();
    const timer = window.setInterval(load, 5000);
    return () => {
      stop = true;
      window.clearInterval(timer);
    };
  }, [session, onUnauthorized, botId]);

  async function more() {
    if (cursor === null) return;
    expanded.current = true;
    const path =
      botId === ""
        ? `/decisions?limit=50&cursor=${encodeURIComponent(cursor)}`
        : `/decisions?limit=50&bot_id=${encodeURIComponent(botId)}&cursor=${encodeURIComponent(cursor)}`;
    try {
      const page = await apiGet<Schemas["DecisionPage"]>(session, path);
      setRows((current) => [...current, ...page.items]);
      setCursor(page.next_cursor);
    } catch (caught) {
      expanded.current = false;
      if (caught instanceof ApiCallError && caught.status === 401) {
        onUnauthorized();
        return;
      }
      setError(asError(caught, "Не вдалося прочитати наступну сторінку"));
    }
  }

  return (
    <section className="stack">
      <h2>Журнал рішень</h2>
      {botsPartial ? <Truncated what="ботів у фільтрі" /> : null}
      <label>
        Бот
        <select value={botId} onChange={(event) => setBotId(event.target.value)}>
          <option value="">Усі</option>
          {bots.map((bot) => (
            <option key={bot.id} value={bot.id}>
              {bot.symbol} ({bot.mode})
            </option>
          ))}
        </select>
      </label>
      <ErrorBanner error={error} />
      {rows.length === 0 ? <p className="muted">Записів немає.</p> : null}
      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              <th>
                Час <FieldHelp id="column.decision.time" />
              </th>
              <th>
                Символ <FieldHelp id="bot.symbol" />
              </th>
              <th>
                Етап <FieldHelp id="column.decision.stage" />
              </th>
              <th>
                Рішення <FieldHelp id="column.decision.decision" />
              </th>
              <th>
                Причина <FieldHelp id="column.decision.reason" />
              </th>
              <th>
                p <FieldHelp id="metric.probability" />
              </th>
              <th>
                Вигода <FieldHelp id="metric.ev" />
              </th>
              <th>
                Slippage <FieldHelp id="column.decision.slippage" />
              </th>
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => (
              <tr key={row.id}>
                <td><Time ms={row.ts_ms} /></td>
                <td>{row.symbol}</td>
                <td>{row.stage}</td>
                <td>{row.decision}</td>
                <td>{formatText(row.reason_code)}</td>
                <td>{formatText(row.probability)}</td>
                <td>{formatText(row.expected_edge_atr)}</td>
                <td>{formatText(row.slippage_atr)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {cursor !== null ? (
        <button type="button" onClick={() => void more()}>
          Старіші записи
        </button>
      ) : null}
    </section>
  );
}
