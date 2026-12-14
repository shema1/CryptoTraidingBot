import { formatLocal, formatUtc } from "../format";

// Local time with the zone offset written out; UTC (what the API sent) is in the tooltip.
export function Time({ ms }: { ms: number | null }) {
  if (ms === null) return <>—</>;
  const date = new Date(ms);
  if (Number.isNaN(date.getTime())) return <>{ms}</>;
  return (
    <time dateTime={date.toISOString()} title={formatUtc(ms)}>
      {formatLocal(ms)}
    </time>
  );
}
