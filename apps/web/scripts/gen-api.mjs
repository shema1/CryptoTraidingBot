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
const check = process.argv.includes("--check");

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

if (check) {
  let current;
  try {
    current = readFileSync(outFile, "utf8");
  } catch {
    console.error("gen:api: src/api/schema.ts is missing. Run npm run gen:api.");
    process.exit(1);
  }
  if (current !== output) {
    console.error("gen:api: src/api/schema.ts is out of date. Run npm run gen:api and commit the file.");
    process.exit(1);
  }
  console.log("gen:api: types are up to date");
} else {
  mkdirSync(path.dirname(outFile), { recursive: true });
  writeFileSync(outFile, output);
  console.log("gen:api: wrote src/api/schema.ts");
}
