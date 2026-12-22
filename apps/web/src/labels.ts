// Help ids for values the API already named. Unknown codes stay as text, without a guessed hint.

import { helpEntries } from "./help/resolve";

const BOT_STATUSES = [
  "STOPPED",
  "STARTING",
  "RUNNING",
  "PAUSED",
  "RECONCILING",
  "ERROR",
  "EMERGENCY_STOP",
] as const;

const PAUSE_REASONS = [
  "DAILY_LOSS",
  "COOLDOWN",
  "DATA_GAP",
  "INSTRUMENT_NOT_TRADING",
  "MODEL_SWAP",
  "DRIFT",
  "MODEL_UNDERPERFORMS",
  "UNKNOWN_POSITION",
  "FOREIGN_HOST_ORDERS",
  "LEVERAGE_MISMATCH",
  "MANUAL",
] as const;

const RISK_STATUSES = ["NORMAL", "RESTRICTED", "HALTED"] as const;
const MODEL_STATUSES = ["TRAINED", "CANDIDATE", "APPROVED", "RETIRED", "MECHANICAL"] as const;
const JOB_STATUSES = ["QUEUED", "RUNNING", "DONE", "FAILED", "CANCELED"] as const;
const TRIAL_STATES = ["COMPLETE", "PRUNED", "FAILED"] as const;
const POSITION_STATUSES = ["OPEN", "CLOSED", "CLOSED_EXTERNALLY"] as const;
const EMERGENCY_RUN_STATUSES = ["RUNNING", "COMPLETED"] as const;
const EMERGENCY_STEP_STATUSES = ["STARTED", "SUCCEEDED", "FAILED"] as const;

function known(value: string, allowed: readonly string[]): boolean {
  return allowed.includes(value);
}

export function botStatusHelp(status: string): string | undefined {
  return known(status, BOT_STATUSES) ? `status.${status}` : undefined;
}

export function pauseHelp(reason: string): string | undefined {
  return known(reason, PAUSE_REASONS) ? `status.pause.${reason}` : undefined;
}

export function riskStatusHelp(status: string): string | undefined {
  return known(status, RISK_STATUSES) ? `status.risk.${status}` : undefined;
}

export function modelStatusHelp(status: string): string | undefined {
  return known(status, MODEL_STATUSES) ? `status.model.${status}` : undefined;
}

export function jobStatusHelp(status: string): string | undefined {
  return known(status, JOB_STATUSES) ? `status.job.${status}` : undefined;
}

export function trialStateHelp(state: string): string | undefined {
  return known(state, TRIAL_STATES) ? `status.trial.${state}` : undefined;
}

export function orderStateHelp(state: string): string | undefined {
  const id = state === "SUBMISSION_UNKNOWN" ? "status.SUBMISSION_UNKNOWN" : `status.order.${state}`;
  return helpEntries[id] === undefined ? undefined : id;
}

export const ORDER_STATES = [
  "CREATED",
  "SUBMITTING",
  "SUBMISSION_UNKNOWN",
  "OPEN",
  "PARTIALLY_FILLED",
  "PENDING_CANCEL",
  "FILLED",
  "CANCELED",
  "REJECTED",
  "EXPIRED",
] as const;

// Values the API names by code; the word comes from the help entry, an unknown code stays as it is.
export type CodeGroup =
  | "order.side"
  | "order.type"
  | "order.origin"
  | "order.exit"
  | "strategy"
  | "label_type"
  | "slippage"
  | "slippage.leg";

export function codeHelp(group: CodeGroup, code: string): string | undefined {
  const id = `status.${group}.${code}`;
  return helpEntries[id] === undefined ? undefined : id;
}

export function triggerHelp(trigger: string): string | undefined {
  const id = `status.emergency.trigger.${trigger}`;
  return helpEntries[id] === undefined ? undefined : id;
}

// Decision journal (`decision_log`): stage, decision and reason code. The backend test
// `tests/trading/test_decision_help.py` keeps every code it can write covered.
export function decisionHelp(group: "stage" | "value" | "reason", code: string | null): string | undefined {
  if (code === null) return undefined;
  const id = `status.decision.${group}.${code}`;
  return helpEntries[id] === undefined ? undefined : id;
}

export function positionStatusHelp(status: string): string | undefined {
  return known(status, POSITION_STATUSES) ? `status.position.${status}` : undefined;
}

export function emergencyRunHelp(status: string): string | undefined {
  return known(status, EMERGENCY_RUN_STATUSES) ? `status.emergency.${status}` : undefined;
}

export function emergencyStepHelp(status: string): string | undefined {
  return known(status, EMERGENCY_STEP_STATUSES) ? `status.emergency.${status}` : undefined;
}

export function protectionHelp(status: string | null): string | undefined {
  if (status === "PROTECTED") return "status.protection.PROTECTED";
  if (status === "ENTRY_FILLED_UNPROTECTED") return "status.ENTRY_FILLED_UNPROTECTED";
  return undefined;
}

// ML Studio research codes come from the backend (`app/ml/research_summary.py`). A code without a help entry
// stays as plain text; the backend test `tests/ml/test_research_help.py` keeps every known code covered.
export type ResearchHelpGroup = "verdict" | "stage" | "stage_status" | "reason" | "selection";

export function researchHelp(group: ResearchHelpGroup, code: string | null): string | undefined {
  if (code === null) return undefined;
  const id = `status.research.${group}.${code}`;
  return helpEntries[id] === undefined ? undefined : id;
}

export function researchMetricHelp(key: string): string | undefined {
  const id = `metric.research.${key}`;
  return helpEntries[id] === undefined ? undefined : id;
}

// The help sentence for a code, shown inline as the verdict's reason. Unknown code → the code itself.
export function researchText(group: ResearchHelpGroup, code: string): string {
  const id = researchHelp(group, code);
  return id === undefined ? code : (helpEntries[id]?.short ?? code);
}

// Worker jobs (T6.18): kind, failure code, process state and reason. An unknown code stays as text (M4).
export type JobHelpGroup = "job.kind" | "job.error" | "process" | "process.reason";

export function jobHelp(group: JobHelpGroup, code: string | null): string | undefined {
  if (code === null) return undefined;
  const id = `status.${group}.${code}`;
  return helpEntries[id] === undefined ? undefined : id;
}
