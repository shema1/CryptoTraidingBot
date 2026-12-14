// Canvas prices are JS numbers because Lightweight Charts draws with them.
// The legend keeps the decimal strings from the API. Nothing here sizes an order.

import {
  LineStyle,
  type CandlestickData,
  type CreatePriceLineOptions,
  type SeriesMarker,
  type Time,
  type UTCTimestamp,
} from "lightweight-charts";

import type { Schemas } from "../api/client";

export type ChartBody = Schemas["ChartOut"];
export type ChartCandle = Schemas["ChartCandleOut"];
export type ChartMark = Schemas["ChartMarkOut"];
export type ChartOpen = Schemas["ChartOpenOut"];

// The canvas cannot read CSS variables: these repeat the tokens of app.css.
export const CHART_COLORS = {
  background: "#171d27",
  text: "#e6eaf0",
  grid: "#232c3b",
  border: "#2c3545",
  up: "#3fb67b",
  down: "#ef6461",
  entry: "#94a0b2",
} as const;

const LONG = CHART_COLORS.up;
const SHORT = CHART_COLORS.down;
const ENTRY = CHART_COLORS.entry;

export function barTime(openTimeMs: number): UTCTimestamp {
  return Math.floor(openTimeMs / 1000) as UTCTimestamp;
}

export function utcLabel(time: Time): string {
  if (typeof time !== "number") return "";
  const iso = new Date(time * 1000).toISOString();
  return `${iso.slice(0, 16).replace("T", " ")} UTC`;
}

export function utcTick(time: Time): string {
  if (typeof time !== "number") return "";
  const iso = new Date(time * 1000).toISOString();
  return iso.slice(5, 16).replace("T", " ");
}

export function candleBars(candles: readonly ChartCandle[]): CandlestickData<UTCTimestamp>[] {
  const bars: CandlestickData<UTCTimestamp>[] = [];
  for (const candle of candles) {
    const open = canvasPrice(candle.open);
    const high = canvasPrice(candle.high);
    const low = canvasPrice(candle.low);
    const close = canvasPrice(candle.close);
    if (open === null || high === null || low === null || close === null) continue;
    bars.push({ time: barTime(candle.open_time_ms), open, high, low, close });
  }
  return bars;
}

export function tradeMarkers(
  marks: readonly ChartMark[],
  bars: readonly CandlestickData<UTCTimestamp>[],
): SeriesMarker<UTCTimestamp>[] {
  const times = new Set(bars.map((bar) => bar.time));
  return marks
    .filter((mark) => times.has(barTime(mark.candle_open_time_ms)))
    .map((mark) => {
      const long = mark.side === "LONG";
      return {
        time: barTime(mark.candle_open_time_ms),
        position: long ? "belowBar" : "aboveBar",
        shape: long ? "arrowUp" : "arrowDown",
        color: long ? LONG : SHORT,
        id: mark.position_id,
        text: long ? "L" : "S",
      };
    });
}

export function priceLevels(rows: readonly ChartOpen[]): CreatePriceLineOptions[] {
  const lines: CreatePriceLineOptions[] = [];
  for (const row of rows) {
    pushLevel(lines, row.entry_price, ENTRY, LineStyle.Dashed, "Вхід");
    pushLevel(lines, row.sl_price, SHORT, LineStyle.Solid, "SL");
    pushLevel(lines, row.tp_price, LONG, LineStyle.Solid, "TP");
  }
  return lines;
}

export function mergeChart(current: ChartBody | null, incoming: ChartBody): ChartBody {
  if (current === null || current.symbol !== incoming.symbol || current.timeframe !== incoming.timeframe) {
    return incoming;
  }
  const candles = mergeCandles(current.candles, incoming.candles);
  const times = new Set(candles.map((candle) => candle.open_time_ms));
  const marks = new Map<string, ChartMark>();
  for (const mark of [...current.marks, ...incoming.marks]) {
    if (times.has(mark.candle_open_time_ms)) marks.set(mark.position_id, mark);
  }
  return {
    symbol: incoming.symbol,
    timeframe: incoming.timeframe,
    candles,
    marks: [...marks.values()].sort(
      (a, b) => a.candle_open_time_ms - b.candle_open_time_ms || a.position_id.localeCompare(b.position_id),
    ),
    open_positions: incoming.open_positions,
  };
}

function mergeCandles(current: readonly ChartCandle[], incoming: readonly ChartCandle[]): ChartCandle[] {
  const byTime = new Map<number, ChartCandle>();
  for (const candle of current) byTime.set(candle.open_time_ms, candle);
  for (const candle of incoming) byTime.set(candle.open_time_ms, candle);
  return [...byTime.values()].sort((a, b) => a.open_time_ms - b.open_time_ms);
}

function canvasPrice(value: string): number | null {
  if (value.trim() === "") return null;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : null;
}

function pushLevel(
  lines: CreatePriceLineOptions[],
  value: string | null,
  color: string,
  lineStyle: LineStyle,
  title: string,
): void {
  if (value === null) return;
  const price = canvasPrice(value);
  if (price === null) return;
  lines.push({ price, color, lineStyle, lineWidth: 1, axisLabelVisible: true, title });
}
