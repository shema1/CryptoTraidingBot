// The three non-data states of a screen. "Empty" is only for a successful answer with nothing in it: while loading
// or after a failure a screen shows Loading or the error, never "there is nothing" (b3-ui.md, M5).
import type { ReactNode } from "react";

export function Loading() {
  return (
    <p className="muted" role="status">
      Завантаження…
    </p>
  );
}

export function Empty({ title, children }: { title: string; children?: ReactNode }) {
  return (
    <div className="card">
      <strong>{title}</strong>
      {children !== undefined ? <div className="muted">{children}</div> : null}
    </div>
  );
}

export function Truncated({ what }: { what: string }) {
  return (
    <p className="banner banner--warn" role="status">
      Список неповний: {what} показано лише частково.
    </p>
  );
}
