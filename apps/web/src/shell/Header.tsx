// Header of every screen (b3-ui.md section 4): link, account chips, protection state, CRITICAL, Emergency Stop.
import { FieldHelp } from "../help/FieldHelp";
import { accountClass, criticalChip, linkChip, protectionChip } from "./chips";
import type { Screen } from "./nav";
import type { ShellData } from "./useShellData";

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

function accountChips(data: ShellData) {
  if (data.accounts === null) return <span className="chip">Акаунти: не перевірено</span>;
  if (data.accounts.length === 0) return <span className="chip">Акаунтів немає</span>;
  return data.accounts.map((row) => (
    <span key={row.account_id} className={accountClass(row, data.accountsFresh)}>
      {row.account_name} <b>{row.mode.toUpperCase()}</b>
    </span>
  ));
}
