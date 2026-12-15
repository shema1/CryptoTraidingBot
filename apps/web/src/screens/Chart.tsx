import { useCallback, useEffect, useRef, useState } from "react";
import {
  CandlestickSeries,
  createChart,
  createSeriesMarkers,
  type IChartApi,
  type IPriceLine,
  type ISeriesApi,
  type ISeriesMarkersPluginApi,
  type Time,
} from "lightweight-charts";

import { ApiCallError, apiGet, type Schemas, type Session } from "../api/client";
import {
  CHART_COLORS,
  candleBars,
  mergeChart,
  priceLevels,
  tradeMarkers,
  utcLabel,
  utcTick,
  type ChartBody,
} from "../chart/plot";
import { usePolled } from "../api/usePolled";
import { asError, type UiError } from "../errors";
import { formatText, formatUsdt } from "../format";
import { FieldHelp } from "../help/FieldHelp";
import { ErrorBanner } from "../ui/ErrorBanner";
import { ModeChip } from "../ui/ModeChip";
import { Empty, SourceState } from "../ui/States";
import { Time as LocalTime } from "../ui/Time";
import { Word } from "../ui/Word";
import { positionStatusHelp, protectionHelp } from "../labels";

type DelayItem = Schemas["DataDelayItem"];

type Props = {
  session: Session;
  onUnauthorized: () => void;
};

const LIMIT = "300";
const POLL_MS = 15_000;

export function ChartScreen({ session, onUnauthorized }: Props) {
  // The list of candle series and the chart itself fail separately: one success never hides the other's error.
  const series = usePolled(
    useCallback(() => apiGet<Schemas["DataDelayResponse"]>(session, "/system/data-delay"), [session]),
    onUnauthorized,
    "Не вдалося прочитати ряди свічок",
    { intervalMs: POLL_MS },
  );
  const [selected, setSelected] = useState<string | null>(null);
  const [view, setView] = useState<ChartBody | null>(null);
  const [error, setError] = useState<UiError | null>(null);
  const [olderError, setOlderError] = useState<UiError | null>(null);
  const [olderExhausted, setOlderExhausted] = useState(false);
  const [loadingOlder, setLoadingOlder] = useState(false);
  const ticket = useRef(0);
  const oldestRef = useRef<number | null>(null);

  const seriesList = series.data?.items ?? [];
  const chosen = seriesList.find((item) => seriesKey(item) === selected) ?? seriesList[0] ?? null;
  const symbol = chosen?.symbol;
  const timeframe = chosen?.timeframe;

  useEffect(() => {
    if (symbol === undefined || timeframe === undefined) return;
    const mine = ++ticket.current;
    oldestRef.current = null;
    let stop = false;
    const load = () => {
      void apiGet<ChartBody>(session, chartPath(symbol, timeframe, null, oldestRef.current))
        .then((body) => {
          if (stop || ticket.current !== mine) return;
          setView((current) => mergeChart(current, body));
          setError(null);
        })
        .catch((caught: unknown) => {
          if (stop || ticket.current !== mine) return;
          if (caught instanceof ApiCallError && caught.status === 401) {
            onUnauthorized();
            return;
          }
          setError(asError(caught, "Не вдалося прочитати графік"));
        });
    };
    setView(null);
    setError(null);
    setOlderError(null);
    setOlderExhausted(false);
    setLoadingOlder(false);
    load();
    const timer = window.setInterval(load, POLL_MS);
    return () => {
      stop = true;
      window.clearInterval(timer);
    };
  }, [session, onUnauthorized, symbol, timeframe]);

  useEffect(() => {
    oldestRef.current = view?.candles[0]?.open_time_ms ?? null;
  }, [view]);

  async function loadOlder(): Promise<void> {
    if (symbol === undefined || timeframe === undefined || view === null || view.candles.length === 0 || loadingOlder) {
      return;
    }
    const mine = ticket.current;
    const oldest = view.candles[0]?.open_time_ms;
    if (oldest === undefined) return;
    setLoadingOlder(true);
    setOlderError(null);
    try {
      const body = await apiGet<ChartBody>(session, chartPath(symbol, timeframe, oldest, null));
      if (ticket.current !== mine) return;
      setView((current) => mergeChart(current, body));
      setOlderExhausted(body.candles.length === 0);
    } catch (caught: unknown) {
      if (ticket.current !== mine) return;
      if (caught instanceof ApiCallError && caught.status === 401) {
        onUnauthorized();
        return;
      }
      setOlderError(asError(caught, "Не вдалося прочитати раніші свічки"));
    } finally {
      if (ticket.current === mine) setLoadingOlder(false);
    }
  }

  return (
    <section className="stack">
      <h2>Графік</h2>
      <div className="row-controls">
        <label>
          <span className="label-line">
            Ряд <FieldHelp id="bot.symbol" /> <FieldHelp id="bot.timeframe" />
          </span>
          <select
            value={chosen === null ? "" : seriesKey(chosen)}
            onChange={(event) => setSelected(event.target.value)}
            disabled={seriesList.length === 0}
          >
            {seriesList.map((item) => (
              <option key={seriesKey(item)} value={seriesKey(item)}>
                {item.symbol} · {item.timeframe}
              </option>
            ))}
          </select>
        </label>
        <button
          type="button"
          onClick={() => void loadOlder()}
          disabled={
            symbol === undefined || view === null || view.candles.length === 0 || olderExhausted || loadingOlder
          }
        >
          {loadingOlder ? "Завантаження…" : "Раніші свічки"}
        </button>
      </div>
      <p className="muted">
        Закриті свічки з бази. Час на шкалі — UTC. Позначки — позиції цього символу. Свічки Testnet у базу не
        пишуться.
      </p>
      <ul className="legend">
        <li>
          <span className="swatch swatch--trade" /> Угода <FieldHelp id="chart.trade" />
        </li>
        <li>
          <span className="swatch swatch--entry" /> Вхід <FieldHelp id="chart.entry" />
        </li>
        <li>
          <span className="swatch swatch--sl" /> SL <FieldHelp id="chart.sl" />
        </li>
        <li>
          <span className="swatch swatch--tp" /> TP <FieldHelp id="chart.tp" />
        </li>
      </ul>
      <SourceState data={series.data} error={series.error} />
      {series.data !== null && chosen === null ? (
        <Empty title="Рядів свічок ще немає">
          Ряд з'являється, коли процес бота завантажив свічки символу бота чи символу досліджень з налаштувань.
        </Empty>
      ) : null}
      {chosen !== null ? <SourceState data={view} error={error} /> : null}
      <ErrorBanner error={olderError} onDismiss={() => setOlderError(null)} />
      {view !== null && view.candles.length === 0 ? (
        <Empty title="Свічок для цього ряду ще немає">Графік з'явиться після першої закритої свічки в базі.</Empty>
      ) : null}
      {olderExhausted ? <p className="muted">Старіших свічок у базі немає.</p> : null}
      {view !== null ? <CandleChart key={`${view.symbol}|${view.timeframe}`} view={view} /> : null}
      {view !== null ? <LegendTable view={view} /> : null}
    </section>
  );
}

function CandleChart({ view }: { view: ChartBody }) {
  const hostRef = useRef<HTMLDivElement>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const seriesRef = useRef<ISeriesApi<"Candlestick", Time> | null>(null);
  const markersRef = useRef<ISeriesMarkersPluginApi<Time> | null>(null);
  const linesRef = useRef<IPriceLine[]>([]);
  const fresh = useRef(true);
  const seenFirst = useRef<number | null>(null);
  const seenCount = useRef(0);

  useEffect(() => {
    const host = hostRef.current;
    if (host === null) return;
    const chart = createChart(host, {
      autoSize: true,
      layout: { background: { color: CHART_COLORS.background }, textColor: CHART_COLORS.text },
      grid: { vertLines: { color: CHART_COLORS.grid }, horzLines: { color: CHART_COLORS.grid } },
      rightPriceScale: { borderColor: CHART_COLORS.border },
      timeScale: {
        borderColor: CHART_COLORS.border,
        timeVisible: true,
        secondsVisible: false,
        tickMarkFormatter: (time: Time) => utcTick(time),
      },
      localization: { timeFormatter: (time: Time) => utcLabel(time) },
    });
    const series = chart.addSeries(CandlestickSeries, {
      upColor: CHART_COLORS.up,
      downColor: CHART_COLORS.down,
      borderVisible: false,
      wickUpColor: CHART_COLORS.up,
      wickDownColor: CHART_COLORS.down,
    });
    chartRef.current = chart;
    seriesRef.current = series;
    markersRef.current = createSeriesMarkers(series, []);
    fresh.current = true;
    return () => {
      chart.remove();
      chartRef.current = null;
      seriesRef.current = null;
      markersRef.current = null;
      linesRef.current = [];
    };
  }, []);

  useEffect(() => {
    const chart = chartRef.current;
    const series = seriesRef.current;
    const markers = markersRef.current;
    if (chart === null || series === null || markers === null) return;
    const range = chart.timeScale().getVisibleLogicalRange();
    const bars = candleBars(view.candles);
    series.setData(bars);
    markers.setMarkers(tradeMarkers(view.marks, bars));
    for (const line of linesRef.current) series.removePriceLine(line);
    linesRef.current = priceLevels(view.open_positions).map((options) => series.createPriceLine(options));
    const first = view.candles[0]?.open_time_ms;
    const previousFirst = seenFirst.current;
    const previousCount = seenCount.current;
    if (fresh.current || range === null) {
      chart.timeScale().fitContent();
    } else if (first !== undefined && previousFirst !== null && first === previousFirst) {
      const atEnd = range.to >= previousCount - 1.5;
      const addedAtEnd = Math.max(0, bars.length - previousCount);
      chart.timeScale().setVisibleLogicalRange({
        from: range.from,
        to: atEnd ? range.to + addedAtEnd : range.to,
      });
    } else if (first !== undefined && previousFirst !== null && first < previousFirst) {
      const added = view.candles.findIndex((candle) => candle.open_time_ms === previousFirst);
      if (added > 0) {
        chart.timeScale().setVisibleLogicalRange({ from: range.from + added, to: range.to + added });
      }
    }
    fresh.current = false;
    seenFirst.current = first ?? null;
    seenCount.current = bars.length;
  }, [view]);

  return <div ref={hostRef} className="chart-host" role="img" aria-label="Свічки" />;
}

function LegendTable({ view }: { view: ChartBody }) {
  const marked = new Set(view.marks.map((mark) => mark.position_id));
  const rows = [
    ...view.marks.map((mark) => ({
      id: mark.position_id,
      mode: mark.mode,
      side: mark.side,
      status: mark.status,
      protection: mark.protection_status,
      entry: mark.entry_price,
      sl: mark.sl_price,
      tp: mark.tp_price,
      pnl: mark.realized_pnl,
      opened: mark.opened_at_ms,
    })),
    ...view.open_positions
      .filter((row) => !marked.has(row.position_id))
      .map((row) => ({
        id: row.position_id,
        mode: row.mode,
        side: row.side,
        status: row.status,
        protection: row.protection_status,
        entry: row.entry_price,
        sl: row.sl_price,
        tp: row.tp_price,
        pnl: row.realized_pnl,
        opened: row.opened_at_ms,
      })),
  ];
  if (rows.length === 0) return <p className="muted">Позначок для цього вікна немає.</p>;
  return (
    <div className="table-wrap">
      <table>
        <thead>
          <tr>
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
              Вхід, USDT <FieldHelp id="chart.entry" />
            </th>
            <th>
              SL, USDT <FieldHelp id="chart.sl" />
            </th>
            <th>
              TP, USDT <FieldHelp id="chart.tp" />
            </th>
            <th>
              PnL <FieldHelp id="column.position.pnl" />
            </th>
            <th>
              Відкрито <FieldHelp id="column.position.opened" />
            </th>
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => (
            <tr key={row.id}>
              <td>
                {row.side} <ModeChip mode={row.mode} />
              </td>
              <td>
                <Word id={positionStatusHelp(row.status)} code={row.status} />
              </td>
              <td>
                <Word id={protectionHelp(row.protection)} code={row.protection} />
              </td>
              <td>{formatText(row.entry)}</td>
              <td>{formatText(row.sl)}</td>
              <td>{formatText(row.tp)}</td>
              <td>{formatUsdt(row.pnl)}</td>
              <td><LocalTime ms={row.opened} /></td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function seriesKey(item: DelayItem): string {
  return `${item.symbol}|${item.timeframe}`;
}

function chartPath(
  symbol: string,
  timeframe: string,
  beforeOpenTimeMs: number | null,
  fromOpenTimeMs: number | null,
): string {
  const params = new URLSearchParams({ symbol, timeframe, limit: LIMIT });
  if (beforeOpenTimeMs !== null) params.set("before_open_time_ms", String(beforeOpenTimeMs));
  if (fromOpenTimeMs !== null) params.set("from_open_time_ms", String(fromOpenTimeMs));
  return `/data/chart?${params.toString()}`;
}
