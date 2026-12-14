// Header of every screen (b3-ui.md section 4): link, account chips, protection state, CRITICAL, Emergency Stop.
import { FieldHelp } from "../help/FieldHelp";
import type { Screen } from "./nav";
import type { Account, ShellData } from "./useShellData";

type Props = {
  data: ShellData;
  onStop: () => void;
  onOpen: (screen: Screen) => void;
  onLeave: () => void;
};

export function Header({ data, onStop, onOpen, onLeave }: Props) {
  const link = linkChip(data);
  const protection = protectionChip(data);
  const critical = criticalChip(data);
  return (
    <header className="header">
      <strong className="brand">TradingBot</strong>
      <span className="header__item">
        <span className={`chip chip--${link.tone}`}>● {link.text}</span>
        <FieldHelp id="status.header.link" />
      </span>
      <span className="header__item">
        {accountChips(data)}
        <FieldHelp id="status.header.accounts" />
      </span>
      <span className="header__spacer" />
      <span className="header__item">
        <button
          type="button"
          className={`chip chip--button chip--${protection.tone}`}
          onClick={() => onOpen(protection.screen)}
        >
          {protection.text}
        </button>
        <FieldHelp id="status.header.protection" />
      </span>
      <span className="header__item">
        <button type="button" className={`chip chip--button chip--${critical.tone}`} onClick={() => onOpen("alerts")}>
          {critical.text}
        </button>
        <FieldHelp id="status.header.critical" />
      </span>
      <button type="button" className="button-stop" onClick={onStop}>
        ■ Emergency Stop
      </button>
      <button type="button" onClick={onLeave}>
        Вийти
      </button>
    </header>
  );
}

type Chip = { text: string; tone: "ok" | "warn" | "bad" | "plain" };

function linkChip(data: ShellData): Chip {
  if (data.health === "unreachable") return { text: "Немає зв'язку", tone: "bad" };
  if (data.health === "degraded") return { text: "Бекенд з відмовою", tone: "bad" };
  if (data.health === "unknown" || data.socket === "connecting") return { text: "Перевіряю зв'язок", tone: "plain" };
  if (data.socket === "closed") return { text: "Живі оновлення обірвано", tone: "warn" };
  return { text: "Зв'язок є", tone: "ok" };
}

function accountChips(data: ShellData) {
  if (data.accounts === null) return <span className="chip">Акаунти: не перевірено</span>;
  if (data.accounts.length === 0) return <span className="chip">Акаунтів немає</span>;
  return data.accounts.map((row) => (
    <span key={row.account_id} className={accountClass(row, data.accountsFresh)}>
      {row.account_name} <b>{row.mode.toUpperCase()}</b>
    </span>
  ));
}

function accountClass(row: Account, fresh: boolean): string {
  return ["chip", row.mode === "live" ? "chip--live" : "", fresh ? "" : "chip--stale"].filter(Boolean).join(" ");
}

function protectionChip(data: ShellData): Chip & { screen: Screen } {
  if (!data.accountsFresh || data.accounts === null) {
    return { text: "Emergency Stop: не вдалося перевірити", tone: "warn", screen: "stop" };
  }
  const stopped = data.accounts.filter((row) => row.emergency_stop !== null).map((row) => row.account_name);
  const halted = data.accounts.filter((row) => row.risk_status === "HALTED").map((row) => row.account_name);
  const parts = [
    stopped.length > 0 ? `Emergency Stop: ${stopped.join(", ")}` : "",
    halted.length > 0 ? `HALTED: ${halted.join(", ")}` : "",
  ].filter(Boolean);
  // HALTED alone is left on the Risk screen; a running stop is handled on its own screen.
  const screen: Screen = stopped.length === 0 && halted.length > 0 ? "risk" : "stop";
  if (parts.length > 0) return { text: parts.join(" · "), tone: "bad", screen };
  return { text: "Emergency Stop: немає", tone: "plain", screen };
}

function criticalChip(data: ShellData): Chip {
  if (!data.alertsFresh || data.alerts === null) return { text: "CRITICAL: не вдалося перевірити", tone: "warn" };
  const total = data.alerts.length;
  if (total === 0) return { text: "CRITICAL: немає", tone: "plain" };
  const open = data.alerts.filter((alert) => !alert.acknowledged).length;
  return { text: `CRITICAL: ${total} · не підтверджено ${open}`, tone: "bad" };
}
