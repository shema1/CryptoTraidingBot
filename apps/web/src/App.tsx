import { useCallback, useState } from "react";

import { HelpReview } from "./help/HelpReview";
import type { Session } from "./api/client";
import { Bots } from "./screens/Bots";
import { Dashboard } from "./screens/Dashboard";
import { ChartScreen } from "./screens/Chart";
import { Decisions } from "./screens/Decisions";
import { Gate } from "./screens/Gate";
import { Positions } from "./screens/Positions";
import { RiskScreen } from "./screens/Risk";
import { Studio } from "./screens/Studio";

import "./app.css";

type Screen = "dashboard" | "bots" | "chart" | "positions" | "decisions" | "studio" | "risk" | "help";

const SCREENS: readonly { id: Screen; label: string }[] = [
  { id: "dashboard", label: "Дашборд" },
  { id: "bots", label: "Боти" },
  { id: "chart", label: "Графік" },
  { id: "positions", label: "Позиції" },
  { id: "decisions", label: "Журнал" },
  { id: "studio", label: "ML Studio" },
  { id: "risk", label: "Ризики" },
  { id: "help", label: "Довідка" },
];

export function App() {
  const [session, setSession] = useState<Session | null>(null);
  const [screen, setScreen] = useState<Screen>("dashboard");
  const leave = useCallback(() => setSession(null), []);

  if (session === null) {
    return (
      <main className="app">
        <Gate onEnter={setSession} />
      </main>
    );
  }

  return (
    <main className="app">
      <div className="top">
        <nav className="nav" aria-label="Розділи">
          {SCREENS.map((item) => (
            <button
              key={item.id}
              type="button"
              aria-current={screen === item.id ? "page" : undefined}
              onClick={() => setScreen(item.id)}
            >
              {item.label}
            </button>
          ))}
        </nav>
        <button type="button" onClick={leave}>
          Вийти
        </button>
      </div>
      {screen === "dashboard" ? <Dashboard session={session} onUnauthorized={leave} /> : null}
      {screen === "bots" ? <Bots session={session} onUnauthorized={leave} /> : null}
      {screen === "chart" ? <ChartScreen session={session} onUnauthorized={leave} /> : null}
      {screen === "positions" ? <Positions session={session} onUnauthorized={leave} /> : null}
      {screen === "decisions" ? <Decisions session={session} onUnauthorized={leave} /> : null}
      {screen === "studio" ? <Studio session={session} onUnauthorized={leave} /> : null}
      {screen === "risk" ? <RiskScreen session={session} onUnauthorized={leave} /> : null}
      {screen === "help" ? <HelpReview /> : null}
    </main>
  );
}
