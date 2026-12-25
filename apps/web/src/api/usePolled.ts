// One source of screen data: its last value and its own failure. A success of one source never hides the failure
// of another, and `data: null` means "not received yet", never "there is nothing" (b3-ui.md, M5).
import { useCallback, useEffect, useRef, useState, type Dispatch } from "react";

import { asError, type UiError } from "../errors";
import { ApiCallError } from "./client";

export const POLL_MS = 5_000;

export type Polled<T> = {
  // The last answer; kept after a later failure (the screen then says it is stale).
  data: T | null;
  error: UiError | null;
  // For a fresher value from a command answer or the socket. A no-op until the first answer.
  update: Dispatch<(current: T) => T>;
};

type State<T> = { load: unknown; data: T | null; error: UiError | null };

// After a failed read the last answer of the same source stays, marked by the error; another source's is dropped.
export function afterFailure<T>(previous: State<T>, load: unknown, error: UiError): State<T> {
  return { load, data: previous.load === load ? previous.data : null, error };
}

// What a screen says about one source (ui/States.tsx): old data after a failure is "stale", never shown as current.
export function sourceNotice(data: unknown, error: UiError | null): "loading" | "no_data" | "stale" | null {
  if (error === null) return data === null ? "loading" : null;
  return data === null ? "no_data" : "stale";
}

// `load` must be stable (useCallback): a new function is a new source, and the old answer is dropped.
// `tick` asks for an immediate reload of the same source. `intervalMs: null` loads once per source and tick.
export function usePolled<T>(
  load: () => Promise<T>,
  onUnauthorized: () => void,
  fallback: string,
  { intervalMs = POLL_MS, tick = 0 }: { intervalMs?: number | null; tick?: number } = {},
): Polled<T> {
  const [state, setState] = useState<State<T>>({ load, data: null, error: null });
  // A slow old answer must not overwrite a newer one.
  const sequence = useRef(0);
  const applied = useRef(0);

  useEffect(() => {
    let stop = false;
    const read = () => {
      sequence.current += 1;
      const mine = sequence.current;
      const current = () => {
        if (stop || mine < applied.current) return false;
        applied.current = mine;
        return true;
      };
      void load()
        .then((data) => {
          if (current()) setState({ load, data, error: null });
        })
        .catch((caught: unknown) => {
          if (!current()) return;
          if (caught instanceof ApiCallError && caught.status === 401) {
            onUnauthorized();
            return;
          }
          const error = asError(caught, fallback);
          setState((previous) => afterFailure(previous, load, error));
        });
    };
    read();
    const timer = intervalMs === null ? null : window.setInterval(read, intervalMs);
    return () => {
      stop = true;
      if (timer !== null) window.clearInterval(timer);
    };
  }, [load, onUnauthorized, fallback, intervalMs, tick]);

  const update = useCallback((change: (current: T) => T) => {
    setState((previous) => (previous.data === null ? previous : { ...previous, data: change(previous.data) }));
  }, []);

  const own = state.load === load;
  return { data: own ? state.data : null, error: own ? state.error : null, update };
}
