// Archives closed Linear issues: archived ones do not count against the free plan's 250 issues, and the Linear UI
// has no way to archive by hand. Run by the owner with a personal API key; nothing changes without --apply.
//
//   node scripts/linear-archive.mjs --closed            every branch in which all issues are closed
//   node scripts/linear-archive.mjs GEN-99..GEN-128     the listed issues (numbers, ranges)
//   … --apply                                           archive them; without it the list is only shown
//
// The key comes from LINEAR_API_KEY, or else from the system keychain item "linear-archive" that the owner adds
// once (see .agents/skills/archive/SKILL.md). The script never prints or stores it. Linear archives an issue together with its
// sub-issues, so an issue with an open sub-issue is never archived.

import { execFileSync } from "node:child_process";

const API = "https://api.linear.app/graphql";
const KEY = (process.env.LINEAR_API_KEY || keychainKey()).trim();
const CLOSED = new Set(["completed", "canceled", "duplicate"]);

const args = process.argv.slice(2);
const apply = args.includes("--apply");
const closed = args.includes("--closed");
const wanted = args.filter((arg) => !arg.startsWith("--")).flatMap(expand);

function expand(arg) {
  const match = /^([A-Z]+)-(\d+)(?:\.\.(?:\1-)?(\d+))?$/i.exec(arg);
  if (!match) fail(`Не розумію «${arg}». Приклади: GEN-60 або GEN-99..GEN-128.`);
  const [, team, from, to = from] = match;
  if (Number(to) < Number(from)) fail(`Діапазон «${arg}» записано навпаки.`);
  return Array.from({ length: Number(to) - Number(from) + 1 }, (_, index) => `${team.toUpperCase()}-${Number(from) + index}`);
}

function keychainKey() {
  const [command, ...rest] = process.platform === "darwin"
    ? ["security", "find-generic-password", "-s", "linear-archive", "-w"]
    : ["secret-tool", "lookup", "service", "linear-archive"];
  try {
    return execFileSync(command, rest, { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] });
  } catch {
    return ""; // no such item, or no keychain tool here
  }
}

function fail(message) {
  console.error(message);
  process.exit(1);
}

async function request(query, variables = {}) {
  const response = await fetch(API, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: KEY },
    body: JSON.stringify({ query, variables }),
  });
  const body = await response.json().catch(() => null);
  if (!response.ok || body?.errors) throw new Error(body?.errors?.map((error) => error.message).join("; ") || `Linear відповів ${response.status}`);
  return body.data;
}

// Every issue that is not archived yet.
async function activeIssues() {
  const issues = [];
  for (let after = null; ;) {
    const { issues: page } = await request(
      "query($after: String) { issues(first: 100, after: $after) { nodes { id identifier title state { type } parent { identifier } } pageInfo { hasNextPage endCursor } } }",
      { after },
    );
    issues.push(...page.nodes);
    if (!page.pageInfo.hasNextPage) return issues;
    after = page.pageInfo.endCursor;
  }
}

async function main() {
  if (!KEY) fail("Немає ключа Linear: ні в LINEAR_API_KEY, ні у сховищі ключів під назвою «linear-archive». Ключ створюють у Linear → Settings → Account → Security & access.");
  // Checked here so a wrong paste never reaches an error message that would quote it.
  if (!/^lin_api_[\x21-\x7e]+$/.test(KEY)) {
    fail(`Це не особистий ключ Linear: ${KEY.startsWith("lin_api_") ? "є пробіли або сторонні символи" : "він не починається з «lin_api_»"} (${KEY.length} символів).`);
  }
  if (closed === wanted.length > 0) fail("Вкажи або --closed, або номери задач.");

  const issues = await activeIssues();
  const byName = new Map(issues.map((issue) => [issue.identifier, issue]));
  const children = Map.groupBy(issues.filter((issue) => issue.parent), (issue) => issue.parent.identifier);
  const subtree = (issue) => [issue, ...(children.get(issue.identifier) || []).flatMap(subtree)];
  const openIn = (issue) => subtree(issue).filter((entry) => !CLOSED.has(entry.state.type));

  const roots = [];
  if (closed) {
    // A branch starts at an issue without an active parent.
    roots.push(...issues.filter((issue) => !byName.has(issue.parent?.identifier) && openIn(issue).length === 0));
  } else {
    const asked = new Set(wanted);
    for (const name of asked) {
      const issue = byName.get(name);
      if (!issue) { console.log(`  пропущено ${name}: немає серед неархівованих`); continue; }
      const open = openIn(issue);
      if (open.length) { console.log(`  пропущено ${name}: відкриті ${open.map((entry) => entry.identifier).join(", ")}`); continue; }
      // Its parent's archiving takes it along.
      let parent = byName.get(issue.parent?.identifier);
      while (parent && !(asked.has(parent.identifier) && openIn(parent).length === 0)) parent = byName.get(parent.parent?.identifier);
      if (!parent) roots.push(issue);
    }
  }

  const total = roots.reduce((sum, issue) => sum + subtree(issue).length, 0);
  console.log(`\nНеархівованих задач: ${issues.length}. До архіву: ${total}, залишиться ${issues.length - total}.`);
  for (const root of roots) {
    const rest = subtree(root).slice(1).map((entry) => entry.identifier);
    console.log(`  ${root.identifier}  ${root.title}${rest.length ? `  (разом із ${rest.join(", ")})` : ""}`);
  }
  if (!apply) return console.log("\nНічого не змінено. Щоб заархівувати, додай --apply.");

  let done = 0;
  for (const root of roots) {
    try {
      const { issueArchive } = await request("mutation($id: String!) { issueArchive(id: $id) { success } }", { id: root.id });
      if (!issueArchive.success) throw new Error("Linear не підтвердив архівування");
      done += subtree(root).length;
      console.log(`  заархівовано ${root.identifier}`);
    } catch (error) {
      console.log(`  не вдалося ${root.identifier}: ${error.message}`);
      process.exitCode = 1;
    }
  }
  console.log(`\nЗаархівовано: ${done}.`);
}

// "fetch failed" says nothing by itself: the network error is in its cause.
main().catch((error) => fail([error.message, error.cause?.code, error.cause?.message].filter(Boolean).join(": ")));
