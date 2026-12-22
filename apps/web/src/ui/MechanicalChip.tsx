// A bot or a model that only checks the mechanics (T5.18, decision 0065). The flag comes from the API, not from the name.
import { Word } from "./Word";

export function MechanicalChip({ show }: { show: boolean }) {
  if (!show) return null;
  return (
    <span className="chip">
      <Word id="bot.mechanical" code="mechanical" />
    </span>
  );
}
