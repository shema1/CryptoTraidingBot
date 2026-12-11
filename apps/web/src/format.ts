// Display of UTC milliseconds. No trading arithmetic.

export function formatUtc(ms: number | null): string {
  if (ms === null) return "—";
  const date = new Date(ms);
  if (Number.isNaN(date.getTime())) return String(ms);
  return date.toISOString().replace("T", " ").replace("Z", " UTC");
}

export function formatDelay(delayMs: number | null): string {
  if (delayMs === null) return "немає свічок";
  const sign = delayMs < 0 ? "−" : "";
  const abs = Math.abs(delayMs);
  return `${sign}${abs} мс (${sign}${formatSpan(abs)})`;
}

export function formatText(value: string | null): string {
  if (value === null || value === "") return "—";
  return value;
}

function formatSpan(ms: number): string {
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
