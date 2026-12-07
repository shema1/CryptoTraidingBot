import { useState } from "react";

import { HELP_SECTIONS } from "./catalog";
import { FieldHelp } from "./FieldHelp";
import { formatLiveRisk, type LiveBasis } from "./live";
import { fieldConstraints, resolveFieldHelp } from "./resolve";

const SAMPLE_BASIS: LiveBasis = {
  sizingEquityUsd: "1000",
  dayStartEquityUsd: "1000",
  peakEquityUsd: "1000",
};

function initialRiskValues(): Record<string, string> {
  const values: Record<string, string> = {};
  for (const [id, spec] of Object.entries(fieldConstraints)) {
    if (spec.defaultPresent && spec.default !== null && spec.default !== undefined) {
      values[id] = String(spec.default);
    } else if (id === "risk.min_equity_usd") {
      values[id] = "200";
    } else if (id === "risk.max_notional_per_symbol_usd") {
      values[id] = "500";
    } else {
      values[id] = "";
    }
  }
  return values;
}

// Scaffold list so the owner can read §16A texts before the real screens exist.
export function HelpReview() {
  const [basis, setBasis] = useState<LiveBasis>(SAMPLE_BASIS);
  const [values, setValues] = useState(initialRiskValues);

  function setBasisField(key: keyof LiveBasis, next: string) {
    setBasis((current) => ({ ...current, [key]: next }));
  }

  return (
    <div className="help-review">
      <p>
        Тексти довідки. Числа «зараз» рахуються з полів нижче як ілюстрація формули ліміту, не як розмір
        ордера. 1000 USDT тут — приклад, не баланс рахунку.
      </p>
      <div className="help-review__basis">
        <label>
          Капітал для розміру, USDT
          <input
            value={basis.sizingEquityUsd ?? ""}
            onChange={(event) => setBasisField("sizingEquityUsd", event.target.value)}
          />
        </label>
        <label>
          Капітал на 00:00 UTC, USDT
          <input
            value={basis.dayStartEquityUsd ?? ""}
            onChange={(event) => setBasisField("dayStartEquityUsd", event.target.value)}
          />
        </label>
        <label>
          Пік капіталу, USDT
          <input
            value={basis.peakEquityUsd ?? ""}
            onChange={(event) => setBasisField("peakEquityUsd", event.target.value)}
          />
        </label>
      </div>
      {HELP_SECTIONS.map((section) => (
        <section key={section.title} aria-labelledby={`help-${section.ids[0]}`}>
          <h2 id={`help-${section.ids[0]}`}>{section.title}</h2>
          <ul className="help-review__list">
            {section.ids.map((id) => {
              const help = resolveFieldHelp(id);
              const risk = id.startsWith("risk.");
              const value = values[id];
              const live = risk ? formatLiveRisk(id, value, basis) : undefined;
              return (
                <li key={id}>
                  <p className="help-review__id">
                    <code>{id}</code>
                    <FieldHelp id={id} value={risk ? value : undefined} basis={risk ? basis : undefined} />
                  </p>
                  {risk ? (
                    <label>
                      Значення
                      <input
                        value={value ?? ""}
                        onChange={(event) =>
                          setValues((current) => ({ ...current, [id]: event.target.value }))
                        }
                      />
                    </label>
                  ) : null}
                  <p>{help?.short}</p>
                  {help?.level === "popover" && help.long !== undefined ? <p>{help.long}</p> : null}
                  {live !== undefined ? (
                    <p>
                      <strong>Зараз. </strong>
                      {live}
                    </p>
                  ) : null}
                  {help?.level === "popover" && help.example !== undefined ? (
                    <p>
                      <strong>Приклад. </strong>
                      {help.example}
                    </p>
                  ) : null}
                  {help?.defaultLabel !== undefined ? (
                    <p>
                      <strong>За замовчуванням: </strong>
                      {help.defaultLabel}
                    </p>
                  ) : null}
                  {help?.rangeLabel !== undefined ? (
                    <p>
                      <strong>Діапазон: </strong>
                      {help.rangeLabel}
                    </p>
                  ) : null}
                  {help?.warning !== undefined ? (
                    <p className="help-review__warning">
                      <strong>Попередження. </strong>
                      {help.warning}
                    </p>
                  ) : null}
                </li>
              );
            })}
          </ul>
        </section>
      ))}
    </div>
  );
}
