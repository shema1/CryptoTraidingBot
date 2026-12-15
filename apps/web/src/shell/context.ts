// What every screen needs from the shell: whether a command may be sent now, and the one Emergency Stop dialog.
import { createContext, useContext } from "react";

import type { CommandKind, LinkState } from "./link";
import type { Screen } from "./nav";
import type { Alert } from "./useShellData";

export type ShellValue = {
  link: LinkState;
  allowed: (kind: CommandKind) => boolean;
  // A move to another screen by a button (never automatic).
  openScreen: (screen: Screen) => void;
  // "all" or an account id.
  openStop: (scope: string) => void;
  // Read synchronously: a late confirmation demand must not open over (or replace) the stop dialog.
  stopIsOpen: () => boolean;
  // Grows after a stop was sent: screens reload their state.
  stopTick: number;
  // The last known CRITICAL alerts; null until the first answer.
  alerts: Alert[] | null;
};

export const ShellContext = createContext<ShellValue | null>(null);

export function useShell(): ShellValue {
  const value = useContext(ShellContext);
  if (value === null) throw new Error("useShell поза Shell");
  return value;
}
