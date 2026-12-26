// Error codes of the API and of the client itself → the help entry with the plain-language text.
// The Record over `Schemas["ErrorCode"]` makes `typecheck` fail when the backend adds a code without a text.
import { ApiCallError, type ClientErrorCode, type Schemas } from "./api/client";

type KnownCode = Schemas["ErrorCode"] | ClientErrorCode;

export const ERROR_HELP: Record<KnownCode, string> = {
  HOST_NOT_ALLOWED: "error.HOST_NOT_ALLOWED",
  ORIGIN_NOT_ALLOWED: "error.ORIGIN_NOT_ALLOWED",
  AUTH_REQUIRED: "error.AUTH_REQUIRED",
  AUTH_INVALID: "error.AUTH_INVALID",
  IDEMPOTENCY_KEY_REQUIRED: "error.IDEMPOTENCY_KEY_REQUIRED",
  IDEMPOTENCY_KEY_INVALID: "error.IDEMPOTENCY_KEY_INVALID",
  IDEMPOTENCY_KEY_REUSED: "error.IDEMPOTENCY_KEY_REUSED",
  IDEMPOTENCY_REQUEST_IN_PROGRESS: "error.IDEMPOTENCY_REQUEST_IN_PROGRESS",
  IDEMPOTENCY_RESULT_UNKNOWN: "error.IDEMPOTENCY_RESULT_UNKNOWN",
  IDEMPOTENCY_STORE_UNAVAILABLE: "error.IDEMPOTENCY_STORE_UNAVAILABLE",
  REQUEST_TOO_LARGE: "error.REQUEST_TOO_LARGE",
  VALIDATION_ERROR: "error.VALIDATION_ERROR",
  NOT_FOUND: "error.NOT_FOUND",
  METHOD_NOT_ALLOWED: "error.METHOD_NOT_ALLOWED",
  HTTP_ERROR: "error.HTTP_ERROR",
  INSTANCE_LOCK_LOST: "error.INSTANCE_LOCK_LOST",
  DATABASE_UNAVAILABLE: "error.DATABASE_UNAVAILABLE",
  TRADING_UNAVAILABLE: "error.TRADING_UNAVAILABLE",
  ACCOUNT_NOT_ASSEMBLED: "error.ACCOUNT_NOT_ASSEMBLED",
  ALERTS_UNAVAILABLE: "error.ALERTS_UNAVAILABLE",
  ALERT_NOT_FOUND: "error.ALERT_NOT_FOUND",
  BOT_NOT_FOUND: "error.BOT_NOT_FOUND",
  ACCOUNT_NOT_FOUND: "error.ACCOUNT_NOT_FOUND",
  MODEL_NOT_FOUND: "error.MODEL_NOT_FOUND",
  EXPERIMENT_NOT_FOUND: "error.EXPERIMENT_NOT_FOUND",
  TRIAL_NOT_FOUND: "error.TRIAL_NOT_FOUND",
  POSITION_NOT_FOUND: "error.POSITION_NOT_FOUND",
  ORDER_NOT_FOUND: "error.ORDER_NOT_FOUND",
  JOB_NOT_FOUND: "error.JOB_NOT_FOUND",
  RISK_CONFIG_NOT_FOUND: "error.RISK_CONFIG_NOT_FOUND",
  RISK_CONFIG_INVALID: "error.RISK_CONFIG_INVALID",
  ACCOUNT_EXISTS: "error.ACCOUNT_EXISTS",
  HOST_ID_NOT_CONFIGURED: "error.HOST_ID_NOT_CONFIGURED",
  COMMAND_REFUSED: "error.COMMAND_REFUSED",
  CONFIRMATION_REQUIRED: "error.CONFIRMATION_REQUIRED",
  CONFIRMATION_INVALID: "error.CONFIRMATION_INVALID",
  CONFIRMATION_UNAVAILABLE: "error.CONFIRMATION_UNAVAILABLE",
  CONFIRMATION_LOCKED: "error.CONFIRMATION_LOCKED",
  INTERNAL_ERROR: "error.INTERNAL_ERROR",
  NETWORK: "error.NETWORK",
  TIMEOUT: "error.TIMEOUT",
  BAD_RESPONSE: "error.BAD_RESPONSE",
  HTTP: "error.HTTP",
};

// What a screen keeps in its error state: an API failure, or its own sentence (form checks).
export type UiError = ApiCallError | string;

export function asError(caught: unknown, fallback: string): UiError {
  return caught instanceof ApiCallError ? caught : fallback;
}

// A code this build does not know stays visible as it came (M4): no guessed text.
export function errorHelpId(code: string): string | undefined {
  return Object.prototype.hasOwnProperty.call(ERROR_HELP, code) ? ERROR_HELP[code as KnownCode] : undefined;
}

export function retryAfterMs(error: ApiCallError): number | null {
  if (error.code !== "CONFIRMATION_LOCKED") return null;
  const details = error.details;
  if (typeof details !== "object" || details === null || !("retry_after_ms" in details)) return null;
  return typeof details.retry_after_ms === "number" ? details.retry_after_ms : null;
}
