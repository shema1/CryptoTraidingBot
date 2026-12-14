// What the three protection screens (Ризики, Emergency Stop, Сповіщення) share: the account states and the
// chosen account.
import { useCallback, useEffect, useState } from "react";

import { apiGet, type Schemas, type Session } from "../../api/client";
import { usePolled, type Polled } from "../../api/usePolled";

export type Risk = Schemas["RiskStatusOut"];

export function useRiskStatus(session: Session, onUnauthorized: () => void, tick: number): Polled<Schemas["RiskStatusList"]> {
  return usePolled(
    useCallback(() => apiGet<Schemas["RiskStatusList"]>(session, "/risk/status"), [session]),
    onUnauthorized,
    "Не вдалося прочитати стан ризику",
    { tick },
  );
}

// The chosen account. Until a choice is made (or when it is gone) — `preferred`, else the first one; that default
// is then kept, so a later answer cannot switch the account under the person's hands.
export function useSelectedAccount(accounts: readonly Risk[], preferred?: (row: Risk) => boolean) {
  const [chosen, setChosen] = useState<string | null>(null);
  const selected =
    accounts.find((row) => row.account_id === chosen) ??
    (preferred === undefined ? undefined : accounts.find(preferred)) ??
    accounts[0] ??
    null;
  const selectedId = selected?.account_id ?? null;
  useEffect(() => {
    if (selectedId !== null) setChosen(selectedId);
  }, [selectedId]);
  return { selected, choose: setChosen };
}

export function AccountSelect({
  accounts,
  value,
  onChange,
}: {
  accounts: readonly Risk[];
  value: string;
  onChange: (accountId: string) => void;
}) {
  return (
    <label>
      Акаунт
      <select value={value} onChange={(event) => onChange(event.target.value)}>
        {accounts.map((row) => (
          <option key={row.account_id} value={row.account_id}>
            {row.account_name} · {row.mode.toUpperCase()}
          </option>
        ))}
      </select>
    </label>
  );
}
