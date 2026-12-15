import { multiplyDecimal } from "./help/live";

// Display of UTC milliseconds, units and rounding. No trading arithmetic. The API gives UTC; local time is for reading only,
// with the zone offset written next to it and UTC in the tooltip (<Time>).

export function formatUtc(ms: number | null): string {
  if (ms === null) return "—";
  const date = new Date(ms);
  if (Number.isNaN(date.getTime())) return String(ms);
  return date.toISOString().replace("T", " ").replace("Z", " UTC");
}

export function formatLocal(ms: number | null): string {
  if (ms === null) return "—";
  const date = new Date(ms);
  if (Number.isNaN(date.getTime())) return String(ms);
  const day = `${date.getFullYear()}-${two(date.getMonth() + 1)}-${two(date.getDate())}`;
  const clock = `${two(date.getHours())}:${two(date.getMinutes())}:${two(date.getSeconds())}`;
  return `${day} ${clock} ${zoneLabel(-date.getTimezoneOffset())}`;
}

function zoneLabel(offsetMinutes: number): string {
  if (offsetMinutes === 0) return "UTC";
  const sign = offsetMinutes > 0 ? "+" : "−";
  const abs = Math.abs(offsetMinutes);
  const minutes = abs % 60;
  return `UTC${sign}${Math.floor(abs / 60)}${minutes === 0 ? "" : `:${two(minutes)}`}`;
}

function two(value: number): string {
  return String(value).padStart(2, "0");
}

export function formatDelay(delayMs: number | null): string {
  if (delayMs === null) return "немає свічок";
  const sign = delayMs < 0 ? "−" : "";
  return `${sign}${formatSpan(Math.abs(delayMs))}`;
}

export function formatText(value: string | null): string {
  if (value === null || value === "") return "—";
  return value;
}

export function formatSpan(ms: number): string {
  if (ms < 1000) return `${ms} мс`;
  const seconds = Math.floor(ms / 1000);
  const hours = Math.floor(seconds / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  const rest = seconds % 60;
  if (hours > 0) return `${hours} год ${minutes} хв`;
  if (minutes > 0) return `${minutes} хв ${rest} с`;
  return `${rest} с`;
}

// Display rounding of a decimal string from the API (metrics, USDT sums). Only for reading: nothing is computed
// from the result. A value that is not a finite number stays as the API sent it.
const decimalFormats = new Map<number, Intl.NumberFormat>();

export function formatDecimal(value: string | null | undefined, digits: number): string {
  if (value === null || value === undefined || value === "") return "—";
  const number = Number(value);
  if (!Number.isFinite(number)) return value;
  let format = decimalFormats.get(digits);
  if (format === undefined) {
    format = new Intl.NumberFormat("en-US", { maximumFractionDigits: digits, useGrouping: false });
    decimalFormats.set(digits, format);
  }
  const text = format.format(number);
  return text === "-0" ? "0" : text;
}

export function formatUsdt(value: string | null | undefined): string {
  if (value === null || value === undefined || value === "") return "—";
  return `${formatDecimal(value, 2)} USDT`;
}

// The API gives fractions of 1 (`0.034`). A value the exact multiplication does not take stays a fraction.
export function formatPercent(fraction: string | null | undefined): string {
  if (fraction === null || fraction === undefined || fraction === "") return "—";
  const percent = multiplyDecimal(fraction, "100");
  return percent === undefined ? `${fraction} (частка)` : `${formatDecimal(percent, 2)} %`;
}

export const DAY_MS = 86_400_000;

// A UTC day as `YYYY-MM-DD` (job ranges are whole UTC days).
export function formatUtcDay(ms: number): string {
  const date = new Date(ms);
  if (Number.isNaN(date.getTime())) return String(ms);
  return date.toISOString().slice(0, 10);
}

// The value of `<input type="date">` read as the start of that UTC day; empty or malformed → null.
// Input only: the backend checks the bounds and the day alignment itself.
export function utcDayStartMs(value: string): number | null {
  const match = /^(\d{4})-(\d{2})-(\d{2})$/u.exec(value);
  if (match === null) return null;
  const ms = Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
  return Number.isNaN(ms) ? null : ms;
}
