import { FieldHelp } from "./help/FieldHelp";

// Scaffold until T6.7–T6.10 replace it with real screens. No trading logic here (TZ §16).
export function App() {
  return (
    <main style={{ fontFamily: "system-ui, sans-serif", padding: "2rem", maxWidth: "40rem" }}>
      <h1>Crypto Trading Bot</h1>
      <p>Каркас веб-інтерфейсу. Дашборд, боти й ризики з'являться на етапі 6.</p>
      <section aria-labelledby="help-sample-title">
        <h2 id="help-sample-title">Зразок підказки</h2>
        <p>
          Ризик на угоду
          <FieldHelp id="risk.risk_per_trade_pct" />
        </p>
        <p>
          Статус PAUSED
          <FieldHelp id="status.PAUSED" />
        </p>
      </section>
    </main>
  );
}
