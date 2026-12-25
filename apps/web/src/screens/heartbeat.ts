// What the dashboard says about the trading loop. An old "the loop is alive" must not stay on screen once it can no
// longer be checked.

export function heartbeatState(
  problems: readonly string[] | null,
  { failed, unreachable }: { failed: boolean; unreachable: boolean },
): { stale: boolean; label: string; help: string } {
  const stale = failed || unreachable;
  if (stale) return { stale, label: "Не вдалося перевірити, чи живий цикл", help: "status.heartbeat.unknown" };
  if (problems === null) return { stale, label: "Живість невідома", help: "status.heartbeat.unknown" };
  if (problems.length === 0) return { stale, label: "Цикл живий", help: "status.heartbeat.alive" };
  return { stale, label: "Цикл не живий", help: "metric.heartbeat" };
}
