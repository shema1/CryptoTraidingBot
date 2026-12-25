// The frame of the signed-in UI: header, link banner, navigation by goals and the screen itself.
import { useCallback, useMemo, useRef, useState } from "react";

import type { Session } from "../api/client";
import { StopDialog } from "../confirm/StopDialog";
import { HelpReview } from "../help/HelpReview";
import { AlertsScreen } from "../screens/Alerts";
import { Bots } from "../screens/Bots";
import { ChartScreen } from "../screens/Chart";
import { Dashboard } from "../screens/Dashboard";
import { Decisions } from "../screens/Decisions";
import { EmergencyStopScreen } from "../screens/EmergencyStop";
import { JobsScreen } from "../screens/Jobs";
import { Orders } from "../screens/Orders";
import { Positions } from "../screens/Positions";
import { RiskScreen } from "../screens/Risk";
import { Studio } from "../screens/Studio";
import { ScreenBoundary } from "../ui/ScreenBoundary";
import { Time } from "../ui/Time";
import { linkBanner } from "./chips";
import { ShellContext, type ShellValue } from "./context";
import { Header } from "./Header";
import { commandAllowed, type LinkState } from "./link";
import { loadScreen, NAV_GROUPS, saveScreen, type Screen } from "./nav";
import { useShellData, type ShellData } from "./useShellData";

export function Shell({ session, onLeave }: { session: Session; onLeave: () => void }) {
  const [screen, setScreen] = useState<Screen>(loadScreen);
  const [stopScope, setStopScope] = useState<string | null>(null);
  const [stopTick, setStopTick] = useState(0);
  const [notice, setNotice] = useState<string | null>(null);
  const stopOpen = useRef(false);
  const data = useShellData(session, onLeave, stopTick);

  const openStop = useCallback((scope: string) => {
    stopOpen.current = true;
    setStopScope(scope);
  }, []);
  const closeStop = useCallback(() => {
    stopOpen.current = false;
    setStopScope(null);
  }, []);

  const go = useCallback((next: Screen) => {
    saveScreen(next);
    setScreen(next);
  }, []);

  const value = useMemo<ShellValue>(() => {
    const link: LinkState = { health: data.health, socket: data.socket };
    return {
      link,
      allowed: (kind) => commandAllowed(kind, link),
      openScreen: go,
      openStop,
      stopIsOpen: () => stopOpen.current,
      stopTick,
      alerts: data.alerts,
    };
  }, [data.health, data.socket, data.alerts, go, openStop, stopTick]);

  return (
    <ShellContext.Provider value={value}>
      <Header data={data} onStop={() => openStop("all")} onOpen={go} onLeave={onLeave} />
      <LinkBanner data={data} />
      <div className="layout">
        <nav className="nav" aria-label="Розділи">
          {NAV_GROUPS.map((group) => (
            <div key={group.items[0]?.id} className="nav__group">
              {group.title !== null ? <div className="nav__title">{group.title}</div> : null}
              {group.items.map((item) => (
                <button
                  key={item.id}
                  type="button"
                  aria-current={screen === item.id ? "page" : undefined}
                  onClick={() => go(item.id)}
                >
                  {item.label}
                </button>
              ))}
            </div>
          ))}
        </nav>
        <main className="app">
          {notice !== null ? (
            <div className="banner banner--ok banner--row" role="status">
              <span>{notice}</span>
              <button type="button" onClick={() => setNotice(null)}>
                Сховати
              </button>
            </div>
          ) : null}
          <ScreenBoundary key={screen}>
            {screen === "dashboard" ? <Dashboard session={session} onUnauthorized={onLeave} /> : null}
            {screen === "bots" ? <Bots session={session} onUnauthorized={onLeave} /> : null}
            {screen === "chart" ? <ChartScreen session={session} onUnauthorized={onLeave} /> : null}
            {screen === "positions" ? <Positions session={session} onUnauthorized={onLeave} /> : null}
            {screen === "orders" ? <Orders session={session} onUnauthorized={onLeave} /> : null}
            {screen === "decisions" ? <Decisions session={session} onUnauthorized={onLeave} /> : null}
            {screen === "studio" ? <Studio session={session} onUnauthorized={onLeave} /> : null}
            {screen === "jobs" ? <JobsScreen session={session} onUnauthorized={onLeave} /> : null}
            {screen === "risk" ? <RiskScreen session={session} onUnauthorized={onLeave} /> : null}
            {screen === "stop" ? <EmergencyStopScreen session={session} onUnauthorized={onLeave} /> : null}
            {screen === "alerts" ? <AlertsScreen session={session} onUnauthorized={onLeave} /> : null}
            {screen === "help" ? <HelpReview /> : null}
          </ScreenBoundary>
        </main>
      </div>
      {stopScope !== null ? (
        <StopDialog
          session={session}
          accounts={data.accounts ?? []}
          initialScope={stopScope}
          onClose={closeStop}
          onDone={(text) => {
            setNotice(text);
            setStopTick((tick) => tick + 1);
          }}
          onUnauthorized={onLeave}
        />
      ) : null}
    </ShellContext.Provider>
  );
}

function LinkBanner({ data }: { data: ShellData }) {
  const kind = linkBanner(data);
  if (kind === "unreachable") {
    return (
      <div className="banner banner--error banner--wide" role="alert">
        <strong>Немає зв'язку з бекендом.</strong>{" "}
        {data.answeredAtMs !== null ? (
          <>
            Дані на екрані — на <Time ms={data.answeredAtMs} />, вони застарілі.{" "}
          </>
        ) : null}
        Перевірте, чи запущений процес бота. Біржовий stop-loss діє й без нього. Emergency Stop і закриття позиції
        лишаються активними.
      </div>
    );
  }
  if (kind === "degraded") {
    const reasons = [
      data.checks?.instance_lock === false ? "втрачено блокування одного екземпляра" : "",
      data.checks?.database === false ? "база даних недоступна" : "",
    ].filter(Boolean);
    return (
      <div className="banner banner--error banner--wide" role="alert">
        <strong>Бекенд працює з відмовою</strong>
        {reasons.length > 0 ? `: ${reasons.join(", ")}` : ""}. Команди, що збільшують ризик або запускають роботу,
        вимкнені. Emergency Stop і закриття позиції лишаються активними.
      </div>
    );
  }
  if (kind === "socket_closed") {
    return (
      <div className="banner banner--warn banner--wide" role="status">
        Живі оновлення обірвано: екрани оновлюються опитуванням. Команди, що збільшують ризик або запускають роботу,
        тимчасово вимкнені.
      </div>
    );
  }
  return null;
}
