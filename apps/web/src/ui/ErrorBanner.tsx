// An error in plain words (text by `error.code` from help.uk.json), the backend's own sentence, and what to do.
// The raw code is in the tooltip; a code without a text is written out as it came.
import { errorHelpId, retryAfterMs, type UiError } from "../errors";
import { formatSpan } from "../format";
import { helpEntries } from "../help/resolve";

export function ErrorBanner({ error, onDismiss }: { error: UiError | null; onDismiss?: () => void }) {
  if (error === null) return null;
  const dismiss =
    onDismiss === undefined ? null : (
      <div>
        <button type="button" onClick={onDismiss}>
          Сховати
        </button>
      </div>
    );
  if (typeof error === "string") {
    return (
      <div className="banner banner--error" role="alert">
        {error}
        {dismiss}
      </div>
    );
  }
  const id = errorHelpId(error.code);
  const help = id === undefined ? undefined : helpEntries[id];
  const wait = retryAfterMs(error);
  return (
    <div className="banner banner--error" role="alert">
      <strong>{help?.short ?? error.message}</strong>{" "}
      {help === undefined ? (
        <code>{error.code}</code>
      ) : (
        <abbr className="error-code" title={`Код помилки: ${error.code}`} aria-label={`Код помилки: ${error.code}`} tabIndex={0}>
          код
        </abbr>
      )}
      {help !== undefined && error.message !== help.short ? <div>{error.message}</div> : null}
      {wait !== null ? <div>Повтор можливий через {formatSpan(wait)}.</div> : null}
      {help?.long !== undefined ? <div className="banner__hint">{help.long}</div> : null}
      {dismiss}
    </div>
  );
}
