// Generate TypeScript types from the backend OpenAPI schema (T6.4).
// The schema is `python -m app.api.schema_export`: no server and no `.env`.
import { spawnSync } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

import openapiTS, { COMMENT_HEADER, astToString } from "openapi-typescript";

const webRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const repoRoot = path.resolve(webRoot, "../..");
const backendDir = path.join(repoRoot, "apps", "backend");
const outFile = path.join(webRoot, "src", "api", "schema.ts");
const fieldsFile = path.join(webRoot, "src", "help", "openapi-fields.json");
const check = process.argv.includes("--check");

// Request bodies whose defaults and ranges the help file must cover (T6.5, TZ §16A.4).
// Key = `<prefix>.<property>`. Statuses, metrics and other copy are help entries without a schema row (T6.6).
const COVERAGE = [{ schema: "RiskLimitsIn", prefix: "risk" }];
const RANGE_KEYS = ["exclusiveMinimum", "minimum", "exclusiveMaximum", "maximum"];

const dumped = spawnSync(
  "uv",
  ["run", "--directory", backendDir, "python", "-m", "app.api.schema_export"],
  { encoding: "utf8", maxBuffer: 32 * 1024 * 1024 },
);

if (dumped.error) {
  console.error(`gen:api: failed to start uv (${dumped.error.message})`);
  process.exit(1);
}
if (dumped.status !== 0) {
  process.stderr.write(dumped.stderr || dumped.stdout || "");
  console.error(`gen:api: schema export exited ${dumped.status ?? "unknown"}`);
  process.exit(dumped.status ?? 1);
}

/** @type {unknown} */
let schema;
try {
  schema = JSON.parse(dumped.stdout);
} catch {
  console.error("gen:api: schema export did not print JSON");
  process.stderr.write(dumped.stderr);
  process.exit(1);
}

const ast = await openapiTS(schema, { alphabetize: true, silent: true });
const output = `${COMMENT_HEADER}${astToString(ast)}`.replace(/\n?$/, "\n");
const fieldsOutput = `${JSON.stringify(coverageFields(schema), null, 2)}\n`;

const outputs = [
  ["src/api/schema.ts", outFile, output],
  ["src/help/openapi-fields.json", fieldsFile, fieldsOutput],
];

if (check) {
  let stale = false;
  for (const [label, file, next] of outputs) {
    let current;
    try {
      current = readFileSync(file, "utf8");
    } catch {
      console.error(`gen:api: ${label} is missing. Run npm run gen:api.`);
      stale = true;
      continue;
    }
    if (current !== next) {
      console.error(`gen:api: ${label} is out of date. Run npm run gen:api and commit the file.`);
      stale = true;
    }
  }
  if (stale) process.exit(1);
  console.log("gen:api: types and field constraints are up to date");
} else {
  for (const [label, file, next] of outputs) {
    mkdirSync(path.dirname(file), { recursive: true });
    writeFileSync(file, next);
    console.log(`gen:api: wrote ${label}`);
  }
}

/** @param {number | string | boolean | null} value */
function normalizeNumber(value) {
  if (typeof value === "number" && Number.isFinite(value) && Number.isInteger(value)) return value;
  return value;
}

/**
 * @param {Record<string, unknown>} node
 * @param {boolean} required
 */
function constraintsFrom(node, required) {
  /** @type {Record<string, unknown>} */
  const spec = { required, defaultPresent: Object.hasOwn(node, "default") };
  if (spec.defaultPresent) spec.default = normalizeNumber(/** @type {number} */ (node.default));
  const branches = [node, ...(/** @type {unknown[]} */ (node.anyOf) ?? []), ...(/** @type {unknown[]} */ (node.oneOf) ?? [])];
  for (const branch of branches) {
    if (typeof branch !== "object" || branch === null) continue;
    const row = /** @type {Record<string, unknown>} */ (branch);
    if (row.type === "string" || row.type === "null") continue;
    for (const key of RANGE_KEYS) {
      if (row[key] !== undefined && spec[key] === undefined) spec[key] = normalizeNumber(/** @type {number} */ (row[key]));
    }
  }
  /** @type {Record<string, unknown>} */
  const ordered = {};
  for (const key of ["required", "defaultPresent", "default", ...RANGE_KEYS]) {
    if (spec[key] !== undefined) ordered[key] = spec[key];
  }
  return ordered;
}

/** @param {any} schema */
function coverageFields(schema) {
  /** @type {Record<string, Record<string, unknown>>} */
  const out = {};
  const components = schema?.components?.schemas ?? {};
  for (const { schema: name, prefix } of COVERAGE) {
    const component = components[name];
    if (!component?.properties) {
      console.error(`gen:api: schema ${name} has no properties`);
      process.exit(1);
    }
    const required = new Set(component.required ?? []);
    for (const field of Object.keys(component.properties).sort()) {
      out[`${prefix}.${field}`] = constraintsFrom(component.properties[field], required.has(field));
    }
  }
  return out;
}
