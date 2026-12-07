import { HelpReview } from "./help/HelpReview";

// Scaffold until T6.7–T6.10 replace it with real screens. No trading logic here (TZ §16).
export function App() {
  return (
    <main style={{ fontFamily: "system-ui, sans-serif", padding: "2rem", maxWidth: "46rem" }}>
      <h1>Crypto Trading Bot</h1>
      <p>Каркас веб-інтерфейсу. Дашборд, боти й ризики з'являться на етапі 6. Нижче — тексти підказок.</p>
      <HelpReview />
    </main>
  );
}
