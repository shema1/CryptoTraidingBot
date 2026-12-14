import { useCallback, useState } from "react";

import type { Session } from "./api/client";
import { Gate } from "./screens/Gate";
import { Shell } from "./shell/Shell";

import "./app.css";

export function App() {
  const [session, setSession] = useState<Session | null>(null);
  const leave = useCallback(() => setSession(null), []);

  if (session === null) {
    return (
      <main className="app app--gate">
        <Gate onEnter={setSession} />
      </main>
    );
  }

  return <Shell session={session} onLeave={leave} />;
}
