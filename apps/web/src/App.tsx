import { useCallback, useState } from "react";

import { HelpReview } from "./help/HelpReview";
import type { Session } from "./api/client";
import { Dashboard } from "./screens/Dashboard";
import { Decisions } from "./screens/Decisions";
import { Gate } from "./screens/Gate";
import { Positions } from "./screens/Positions";

import "./app.css";

type Screen = "dashboard" | "positions" | "decisions" | "help";

const SCREENS: readonly { id: Screen; label: string }[] = [
  { id: "dashboard", label: "Дашборд" },
  { id: "positions", label: "Позиції" },
  { id: "decisions", label: "Журнал" },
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
      {screen === "positions" ? <Positions session={session} onUnauthorized={leave} /> : null}
      {screen === "decisions" ? <Decisions session={session} onUnauthorized={leave} /> : null}
      {screen === "help" ? <HelpReview /> : null}
    </main>
  );
}
