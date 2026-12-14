import { useEffect, useId, useRef, useState, type PointerEvent as ReactPointerEvent } from "react";

import { formatLiveRisk, type LiveBasis } from "./live";
import { resolveFieldHelp } from "./resolve";

import "./field-help.css";

type Props = {
  id: string;
  // Current field value and equity figures already loaded by the screen.
  // Omitted: the popover stays static. Empty string is a real value (funding off).
  value?: string;
  basis?: LiveBasis;
};

// Tooltip: hover, keyboard focus, touch. Popover: click, Enter, touch.
// Both stay open while the pointer is over them and close on Escape (TZ §16A.1, §16A.4).
export function FieldHelp({ id, value, basis }: Props) {
  const help = resolveFieldHelp(id);
  const live = help?.level === "popover" ? formatLiveRisk(id, value, basis) : undefined;
  const descId = useId();
  const rootRef = useRef<HTMLSpanElement>(null);
  const fromPointer = useRef(false);
  const pointerKind = useRef<string>("keyboard");
  const ignoreMouseUntil = useRef(0);
  const [hover, setHover] = useState(false);
  const [keyFocus, setKeyFocus] = useState(false);
  const [pinned, setPinned] = useState(false);
  const [dismissed, setDismissed] = useState(false);
  const popover = help?.level === "popover";
  const open = popover ? pinned : pinned || (!dismissed && (hover || keyFocus));

  useEffect(() => {
    if (!pinned) return;
    const onPointerDown = (event: PointerEvent) => {
      const root = rootRef.current;
      if (root === null || !(event.target instanceof Node) || root.contains(event.target)) return;
      setPinned(false);
      setDismissed(true);
    };
    document.addEventListener("pointerdown", onPointerDown);
    return () => document.removeEventListener("pointerdown", onPointerDown);
  }, [pinned]);

  useEffect(() => {
    if (!open) return;
    const onKey = (event: KeyboardEvent) => {
      if (event.key !== "Escape") return;
      event.preventDefault();
      setPinned(false);
      setDismissed(true);
      const root = rootRef.current;
      const active = document.activeElement;
      if (root !== null && active instanceof HTMLElement && root.contains(active)) {
        root.querySelector("button")?.focus();
      }
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [open]);

  if (help === undefined) {
    return (
      <span className="field-help field-help--missing" role="img" aria-label={`Немає довідки для ${id}`}>
        ?
      </span>
    );
  }

  function onPointerEnter(event: ReactPointerEvent<HTMLSpanElement>) {
    if (event.pointerType !== "mouse" || popover || Date.now() < ignoreMouseUntil.current) return;
    setDismissed(false);
    setHover(true);
  }

  function onPointerLeave(event: ReactPointerEvent<HTMLSpanElement>) {
    if (event.pointerType !== "mouse") return;
    setHover(false);
    setDismissed(false);
  }

  function dismiss() {
    setPinned(false);
    setDismissed(true);
  }

  return (
    <span
      ref={rootRef}
      className="field-help"
      onPointerEnter={onPointerEnter}
      onPointerLeave={onPointerLeave}
      onKeyDown={(event) => {
        if (event.key !== "Escape" || !open) return;
        event.preventDefault();
        event.stopPropagation();
        dismiss();
      }}
    >
      <button
        type="button"
        className="field-help__button"
        aria-label="Довідка"
        aria-describedby={descId}
        aria-expanded={open}
        aria-controls={descId}
        onPointerDown={(event) => {
          fromPointer.current = true;
          pointerKind.current = event.pointerType;
          if (event.pointerType !== "mouse") ignoreMouseUntil.current = Date.now() + 800;
        }}
        onFocus={() => {
          if (fromPointer.current) {
            fromPointer.current = false;
            return;
          }
          setKeyFocus(true);
        }}
        onBlur={() => {
          setKeyFocus(false);
          setDismissed(false);
        }}
        onClick={() => {
          const touch = pointerKind.current === "touch" || pointerKind.current === "pen";
          if (!popover && !touch) return;
          setDismissed(false);
          setPinned((value) => !value);
        }}
      >
        <svg viewBox="0 0 16 16" aria-hidden="true" className="field-help__icon">
          <circle cx="8" cy="8" r="6.25" fill="none" stroke="currentColor" strokeWidth="1.25" />
          <path d="M8 7.2v4.2M8 4.6v.2" fill="none" stroke="currentColor" strokeWidth="1.4" strokeLinecap="round" />
        </svg>
      </button>
      <span
        id={descId}
        role={open ? (popover ? "dialog" : "tooltip") : undefined}
        aria-label={open && popover ? "Пояснення" : undefined}
        data-open={open ? "true" : "false"}
        className="field-help__panel"
      >
        <span className="field-help__line field-help__short">{help.short}</span>
        {popover && help.long !== undefined ? <span className="field-help__line">{help.long}</span> : null}
        {popover && live !== undefined ? (
          <span className="field-help__line">
            <span className="field-help__label">Зараз. </span>
            {live}
          </span>
        ) : null}
        {popover && help.example !== undefined ? (
          <span className="field-help__line">
            <span className="field-help__label">Приклад. </span>
            {help.example}
          </span>
        ) : null}
        {popover && help.defaultLabel !== undefined ? (
          <span className="field-help__line">
            <span className="field-help__label">За замовчуванням: </span>
            {help.defaultLabel}
          </span>
        ) : null}
        {popover && help.rangeLabel !== undefined ? (
          <span className="field-help__line">
            <span className="field-help__label">Діапазон: </span>
            {help.rangeLabel}
          </span>
        ) : null}
        {popover && help.warning !== undefined ? (
          <span className="field-help__line field-help__warning">
            <span className="field-help__label">Попередження. </span>
            {help.warning}
          </span>
        ) : null}
      </span>
    </span>
  );
}
