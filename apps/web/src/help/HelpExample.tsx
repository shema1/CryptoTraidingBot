import "./field-help.css";

// Example sentence from `help.uk.json` in a dialog: always with the «Приклад.» label, the same one the field
// popover uses (FieldHelp). Without it the sentence reads as a description of what the owner is doing now (T6.6).
export function HelpExample({ example }: { example: string }) {
  return (
    <p className="muted help-example">
      <span className="field-help__label">Приклад. </span>
      {example}
    </p>
  );
}
