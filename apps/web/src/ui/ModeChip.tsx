// Mode as the API names it. LIVE is real money and stands out on every screen.
export function ModeChip({ mode }: { mode: string }) {
  return <span className={mode === "live" ? "chip chip--live" : "chip"}>{mode.toUpperCase()}</span>;
}
