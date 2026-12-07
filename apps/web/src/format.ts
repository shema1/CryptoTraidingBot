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
