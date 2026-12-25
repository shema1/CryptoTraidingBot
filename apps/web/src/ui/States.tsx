// The non-data states of a screen. "Empty" is only for a successful answer with nothing in it: while loading
// or after a failure a screen shows Loading or the error, never "there is nothing" (b3-ui.md, M5).
import type { ReactNode } from "react";

import { sourceNotice } from "../api/usePolled";
import type { UiError } from "../errors";
import { useShell } from "../shell/context";
import { ErrorBanner } from "./ErrorBanner";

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

// The state of one source above its content: still loading, failed with nothing to show, or failed over old data.
// With no link at all the banner under the header already says why; each section then only marks its data.
export function SourceState({ data, error }: { data: unknown; error: UiError | null }) {
  const unreachable = useShell().link.health === "unreachable";
  const notice = sourceNotice(data, error);
  if (notice === null) return null;
  if (notice === "loading") return <Loading />;
  return (
    <>
      {unreachable ? null : <ErrorBanner error={error} />}
      <p className="banner banner--warn" role="status">
        {notice === "no_data"
          ? "Не вдалося перевірити: даних немає."
          : "Не вдалося оновити: нижче — останні отримані дані, вони можуть бути застарілими."}
      </p>
    </>
  );
}

export function Truncated({ what }: { what: string }) {
  return (
    <p className="banner banner--warn" role="status">
      Список неповний: {what} показано лише частково.
    </p>
  );
}

// A command is on its way: the buttons are locked, and this says why.
export function Running({ title }: { title: string | null }) {
  if (title === null) return null;
  return (
    <p className="banner" role="status">
      Виконується: {title}…
    </p>
  );
}
