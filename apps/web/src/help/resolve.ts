// Help lookup. Field copy lives in help.uk.json. Defaults and ranges for config
// fields come from openapi-fields.json (generated, TZ §16A.4), never from the copy.
import helpFile from "./help.uk.json" with { type: "json" };
import openApiFields from "./openapi-fields.json" with { type: "json" };

export const FROM_OPENAPI = "from-openapi";

export type HelpLevel = "tooltip" | "popover";

export type HelpEntry = {
  // The word a screen shows instead of the code of a status, reason or field.
  label?: string;
  // What the owner should do about a code listed in "needs attention" (T6.17).
  action?: string;
  short: string;
  long?: string;
  example?: string;
  warning?: string;
  level: HelpLevel;
  default?: typeof FROM_OPENAPI;
  range?: typeof FROM_OPENAPI;
};

export type FieldConstraints = {
  required: boolean;
  defaultPresent: boolean;
  default?: string | number | null;
  exclusiveMinimum?: number;
  minimum?: number;
  exclusiveMaximum?: number;
  maximum?: number;
};

export type ResolvedHelp = HelpEntry & {
  defaultLabel?: string;
  rangeLabel?: string;
};

const ENTRY_KEYS = new Set(["label", "action", "short", "long", "example", "warning", "level", "default", "range"]);
const RANGE_KEYS = ["exclusiveMinimum", "minimum", "exclusiveMaximum", "maximum"] as const;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function requireString(record: Record<string, unknown>, key: string, id: string): string {
  const value = record[key];
  if (typeof value !== "string" || value.trim() === "") {
    throw new Error(`help.uk.json: ${id}.${key} must be a non-empty string`);
  }
  return value;
}

function optionalString(record: Record<string, unknown>, key: string, id: string): string | undefined {
  if (record[key] === undefined) return undefined;
  return requireString(record, key, id);
}

export function parseHelp(raw: unknown): Record<string, HelpEntry> {
  if (!isRecord(raw)) throw new Error("help.uk.json must be an object");
  const entries: Record<string, HelpEntry> = {};
  for (const [id, value] of Object.entries(raw)) {
    if (!isRecord(value)) throw new Error(`help.uk.json: ${id} must be an object`);
    for (const key of Object.keys(value)) {
      if (!ENTRY_KEYS.has(key)) throw new Error(`help.uk.json: ${id} has unknown key ${key}`);
    }
    const level = value.level;
    if (level !== "tooltip" && level !== "popover") {
      throw new Error(`help.uk.json: ${id}.level must be tooltip or popover`);
    }
    const entry: HelpEntry = { short: requireString(value, "short", id), level };
    const label = optionalString(value, "label", id);
    const action = optionalString(value, "action", id);
    const long = optionalString(value, "long", id);
    const example = optionalString(value, "example", id);
    const warning = optionalString(value, "warning", id);
    if (label !== undefined) entry.label = label;
    if (action !== undefined) entry.action = action;
    if (long !== undefined) entry.long = long;
    if (example !== undefined) entry.example = example;
    if (warning !== undefined) entry.warning = warning;
    for (const marker of ["default", "range"] as const) {
      if (value[marker] === undefined) continue;
      if (value[marker] !== FROM_OPENAPI) {
        throw new Error(`help.uk.json: ${id}.${marker} must be "${FROM_OPENAPI}"`);
      }
      entry[marker] = FROM_OPENAPI;
    }
    entries[id] = entry;
  }
  return entries;
}

function optionalBound(record: Record<string, unknown>, key: string, id: string): number | undefined {
  if (record[key] === undefined) return undefined;
  const value = record[key];
  if (typeof value !== "number" || !Number.isFinite(value)) {
    throw new Error(`openapi-fields.json: ${id}.${key} must be a finite number`);
  }
  return value;
}

export function parseConstraints(raw: unknown): Record<string, FieldConstraints> {
  if (!isRecord(raw)) throw new Error("openapi-fields.json must be an object");
  const fields: Record<string, FieldConstraints> = {};
  for (const [id, value] of Object.entries(raw)) {
    if (!isRecord(value)) throw new Error(`openapi-fields.json: ${id} must be an object`);
    if (typeof value.required !== "boolean" || typeof value.defaultPresent !== "boolean") {
      throw new Error(`openapi-fields.json: ${id} needs required and defaultPresent`);
    }
    const spec: FieldConstraints = { required: value.required, defaultPresent: value.defaultPresent };
    if (value.defaultPresent) {
      const fallback = value.default;
      if (typeof fallback !== "string" && typeof fallback !== "number" && fallback !== null) {
        throw new Error(`openapi-fields.json: ${id}.default must be a string, number or null`);
      }
      spec.default = fallback;
    }
    for (const key of RANGE_KEYS) {
      const bound = optionalBound(value, key, id);
      if (bound !== undefined) spec[key] = bound;
    }
    fields[id] = spec;
  }
  return fields;
}

export function formatDefault(spec: FieldConstraints): string {
  if (!spec.defaultPresent) {
    return spec.required ? "немає — поле обов'язкове" : "не задано";
  }
  if (spec.default === null || spec.default === undefined) return "не задано";
  return String(spec.default);
}

export function formatRange(spec: FieldConstraints): string | undefined {
  const low =
    spec.exclusiveMinimum !== undefined
      ? `більше за ${spec.exclusiveMinimum}`
      : spec.minimum !== undefined
        ? `від ${spec.minimum}`
        : undefined;
  const high =
    spec.exclusiveMaximum !== undefined
      ? `менше за ${spec.exclusiveMaximum}`
      : spec.maximum !== undefined
        ? `до ${spec.maximum}`
        : undefined;
  const parts = [low, high].filter((part) => part !== undefined);
  if (parts.length === 0) return undefined;
  return parts.join(" і ");
}

export function helpCoverageProblems(
  catalog: Record<string, FieldConstraints>,
  entries: Record<string, HelpEntry>,
): string[] {
  const problems: string[] = [];
  for (const id of Object.keys(catalog).sort()) {
    const entry = entries[id];
    if (entry === undefined) {
      problems.push(`${id}: немає запису довідки`);
      continue;
    }
    if (entry.level !== "popover") problems.push(`${id}: поле конфігурації має відкриватися як popover`);
    if (entry.default !== FROM_OPENAPI) problems.push(`${id}: default має бути ${FROM_OPENAPI}`);
    if (entry.range !== FROM_OPENAPI) problems.push(`${id}: range має бути ${FROM_OPENAPI}`);
    const spec = catalog[id];
    if (spec === undefined || formatRange(spec) === undefined) problems.push(`${id}: у схемі немає діапазону`);
  }
  for (const [id, entry] of Object.entries(entries)) {
    const wantsSchema = entry.default === FROM_OPENAPI || entry.range === FROM_OPENAPI;
    if (wantsSchema && catalog[id] === undefined) problems.push(`${id}: ${FROM_OPENAPI} без поля в схемі`);
  }
  return problems;
}

export const helpEntries: Record<string, HelpEntry> = parseHelp(helpFile);
export const fieldConstraints: Record<string, FieldConstraints> = parseConstraints(openApiFields);

export function resolveFieldHelp(id: string): ResolvedHelp | undefined {
  const entry = helpEntries[id];
  if (entry === undefined) return undefined;
  const spec = fieldConstraints[id];
  if (entry.default !== FROM_OPENAPI && entry.range !== FROM_OPENAPI) return entry;
  if (spec === undefined) return entry;
  return {
    ...entry,
    ...(entry.default === FROM_OPENAPI ? { defaultLabel: formatDefault(spec) } : {}),
    ...(entry.range === FROM_OPENAPI ? { rangeLabel: formatRange(spec) } : {}),
  };
}
