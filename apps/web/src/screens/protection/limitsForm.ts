// The limits form of one account: what it opens with after each answer of `GET …/config`, and what the entered
// drawdown and daily limits mean for the account right now. Nothing here decides anything: the verdict on the limits
// belongs to RiskGate and the limits monitor.
import { ApiCallError, type Schemas } from "../../api/client";
import { formatUtc } from "../../format";
import { compareDecimal, multiplyDecimal } from "../../help/live";
import { fieldConstraints } from "../../help/resolve";
import type { Risk } from "./shared";

export type Limits = Schemas["RiskLimitsOut"];
export type LimitName = keyof Limits;
type Kind = "decimal" | "int" | "optional";

export type LimitField = {
  name: LimitName;
  help: string;
  kind: Kind;
  // Written as a share of 1: the form shows the same number in percent next to it.
  fraction?: true;
};

export type Draft = Record<LimitName, string>;

// The editable limits of one account, as loaded. `unreadable`: the saved row is broken (409 RISK_CONFIG_INVALID), so
// the form holds the defaults, not the person's values.
export type LimitsForm = {
  accountId: string;
  draft: Draft;
  state: "saved" | "missing" | "unreadable";
  version: number | null;
  loosening: boolean;
};

export const LIMIT_FIELDS: readonly LimitField[] = [
  { name: "risk_per_trade_pct", help: "risk.risk_per_trade_pct", kind: "decimal", fraction: true },
  { name: "max_leverage", help: "risk.max_leverage", kind: "decimal" },
  { name: "max_open_positions", help: "risk.max_open_positions", kind: "int" },
  { name: "max_total_exposure_pct", help: "risk.max_total_exposure_pct", kind: "decimal", fraction: true },
  { name: "max_notional_per_symbol_usd", help: "risk.max_notional_per_symbol_usd", kind: "decimal" },
  { name: "daily_loss_limit_pct", help: "risk.daily_loss_limit_pct", kind: "decimal", fraction: true },
  { name: "max_drawdown_pct", help: "risk.max_drawdown_pct", kind: "decimal", fraction: true },
  { name: "max_consecutive_losses", help: "risk.max_consecutive_losses", kind: "int" },
  { name: "cooldown_bars", help: "risk.cooldown_bars", kind: "int" },
  { name: "max_trades_per_day", help: "risk.max_trades_per_day", kind: "int" },
  { name: "min_liq_distance_sl_multiple", help: "risk.min_liq_distance_sl_multiple", kind: "decimal" },
  { name: "max_slippage_bps", help: "risk.max_slippage_bps", kind: "decimal" },
  { name: "min_equity_usd", help: "risk.min_equity_usd", kind: "decimal" },
  { name: "max_funding_rate_abs", help: "risk.max_funding_rate_abs", kind: "optional", fraction: true },
];

export const DECIMAL = /^\d+(\.\d+)?$/u;

export function savedForm(accountId: string, body: Schemas["RiskConfigOut"]): LimitsForm {
  return {
    accountId,
    draft: draftFrom(body.limits),
    state: "saved",
    version: body.version,
    loosening: body.loosening,
  };
}

// The two refusals that still leave something to fill in. Any other failure opens no form: the limits are unknown.
export function formAfterFailure(accountId: string, caught: unknown): LimitsForm | null {
  if (!(caught instanceof ApiCallError)) return null;
  const empty = { accountId, draft: emptyDraft(), loosening: false };
  if (caught.code === "RISK_CONFIG_NOT_FOUND") return { ...empty, state: "missing", version: null };
  if (caught.code === "RISK_CONFIG_INVALID") {
    return { ...empty, state: "unreadable", version: versionOf(caught.details) };
  }
  return null;
}

function versionOf(details: unknown): number | null {
  if (typeof details !== "object" || details === null || !("version" in details)) return null;
  return typeof details.version === "number" ? details.version : null;
}

// Defaults from the API schema; the fields without a default stay empty and must be filled in.
function emptyDraft(): Draft {
  const draft = {} as Draft;
  for (const field of LIMIT_FIELDS) {
    const value = fieldConstraints[field.help]?.default;
    draft[field.name] = value === undefined || value === null ? "" : String(value);
  }
  return draft;
}

function draftFrom(limits: Limits): Draft {
  const draft = {} as Draft;
  for (const field of LIMIT_FIELDS) {
    const value = limits[field.name];
    draft[field.name] = value === null || value === undefined ? "" : String(value);
  }
  return draft;
}

// Exact, not rounded: a small limit must not read as «0 %».
export function percentOf(raw: string): string | null {
  const text = raw.trim();
  if (!DECIMAL.test(text)) return null;
  const percent = multiplyDecimal(text, "100");
  return percent === undefined ? null : `${percent} %`;
}

// The line after an accepted save. `repaired`: the form was opened over an unreadable row. Nothing was written when
// `changed` is false — somebody else may have repaired the row first, and the blocked entries still need a restart.
export function savedText(body: Schemas["RiskConfigSaved"], repaired: boolean): string {
  if (!body.changed) {
    const same = `Ліміти вже такі, як у формі: чинна версія ${body.version}, нового запису немає.`;
    return repaired
      ? `${same} Якщо після виправлення торговий процес (бекенд) ще не перезапускали, перезапустіть його.`
      : same;
  }
  if (repaired) return `Збережено версію ${body.version}, запис є в журналі. Тепер перезапустіть торговий процес (бекенд).`;
  return body.loosening
    ? `Збережено версію ${body.version}. Це послаблення, його записано в журнал.`
    : `Збережено версію ${body.version}.`;
}

export type Consequence = { text: string; severe: boolean };

// The status only grows within a UTC day (next_risk_status). While the row is unreadable the monitor does not reset it
// at midnight either, so the pause may be yesterday's: the text names the day it began, not «today».
const PAUSED_NOW: Consequence = {
  severe: true,
  text:
    "Акаунт уже на паузі за денним збитком (RESTRICTED): вона діє до кінця доби UTC, коли почалася, і до того " +
    "нові ліміти її не знімуть.",
};

// For the unreadable case: nobody watched the drawdown while the row was broken, so the entered limits may already be
// crossed. HALTED closes the positions and does not wait for a restart. No figures → says so, never «fine».
export function consequencesNow(draft: Draft, risk: Pick<Risk, "equity" | "risk_status">): Consequence[] {
  if (risk.risk_status === "HALTED") {
    return [{ severe: true, text: "Акаунт уже зупинено (HALTED): нові ліміти цього не знімуть." }];
  }
  const restricted = risk.risk_status === "RESTRICTED";
  const equity = risk.equity;
  if (equity === null) {
    return [
      ...(restricted ? [PAUSED_NOW] : []),
      {
        severe: true,
        text:
          "Поточної просадки й результату дня немає, тож порівняти їх із новими межами не можна. Якщо просадка вже " +
          "дійшла до введеної межі, позиції акаунта буде закрито приблизно за хвилину після збереження.",
      },
    ];
  }
  const lines = [
    { text: `Числа зі знімка ${formatUtc(equity.ts_ms)}: відтоді капітал міг змінитися.`, severe: false },
    drawdownNow(draft.max_drawdown_pct, equity.drawdown_pct),
  ];
  // HALTED outranks the daily limit (next_risk_status): with the drawdown reached, a pause is not what happens.
  if (!drawdownReached(draft.max_drawdown_pct, equity.drawdown_pct)) {
    if (restricted) lines.push(PAUSED_NOW);
    lines.push(dailyLossNow(draft.daily_loss_limit_pct, equity.day_pnl_pct, restricted));
  }
  return lines;
}

// Known figures only: an unknown drawdown or an empty limit is not «reached», and the daily line stays.
function drawdownReached(limit: string, current: string | null): boolean {
  return current !== null && percentOf(current) !== null && percentOf(limit) !== null && reached(limit, current);
}

function drawdownNow(limit: string, current: string | null): Consequence {
  const shown = current === null ? null : percentOf(current);
  if (current === null || shown === null) {
    return {
      severe: true,
      text: "Поточна просадка невідома. Якщо вона вже дійшла до введеної межі, позиції буде закрито приблизно за хвилину.",
    };
  }
  const entered = percentOf(limit);
  if (entered === null) return { severe: true, text: `Просадка зараз ${shown}. Введіть межу просадки, щоб порівняти.` };
  return drawdownReached(limit, current)
    ? {
        severe: true,
        text:
          `Просадка зараз ${shown}, введена межа ${entered}: її вже досягнуто. Приблизно за хвилину після збереження ` +
          "акаунт перейде в HALTED, і всі його позиції буде закрито.",
      }
    : { severe: false, text: `Просадка зараз ${shown}, введена межа ${entered}: межі не досягнуто.` };
}

// Decision 0038: the daily limit pauses the bots, it never closes a position.
function dailyLossNow(limit: string, result: string | null, paused: boolean): Consequence {
  const loss = result === null ? null : result.startsWith("-") ? result.slice(1) : "0";
  const shown = loss === null ? null : percentOf(loss);
  if (loss === null || shown === null) {
    return { severe: true, text: "Збиток за день невідомий: чи досягнуто денної межі, сказати не можна." };
  }
  const entered = percentOf(limit);
  if (entered === null) return { severe: true, text: `Збиток за день ${shown}. Введіть денну межу, щоб порівняти.` };
  return reached(limit, loss)
    ? {
        severe: true,
        text:
          `Збиток за день ${shown}, введена межа ${entered}: її вже досягнуто. ` +
          (paused
            ? "Пауза лишиться до 00:00 UTC. "
            : "Приблизно за хвилину після збереження боти акаунта стануть на паузу до 00:00 UTC. ") +
          "Сама денна межа позицій не закриває.",
      }
    : { severe: false, text: `Збиток за день ${shown}, введена межа ${entered}: межі не досягнуто.` };
}

// Reaching the limit already counts (check_drawdown, check_daily_loss). The API cuts its shares to six digits, so the
// limit is cut the same way: a longer limit may warn a little early, never late.
function reached(limit: string, current: string): boolean {
  const cut = limit.trim().replace(/^(\d+\.\d{6})\d+$/u, "$1");
  const order = compareDecimal(current, cut);
  return order === undefined || order >= 0;
}
