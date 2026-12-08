// Help ids for values the API already named. Unknown codes stay as text, without a guessed hint.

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
const MODEL_STATUSES = ["TRAINED", "CANDIDATE", "APPROVED", "RETIRED"] as const;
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
