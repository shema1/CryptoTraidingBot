// Display-only illustrations for risk popovers (TZ §16A.2).
// Formulas match the inequalities in app/risk/limits.py. This is not position
// sizing: the parent passes equity figures it already has (from the API on a
// real screen). Decimal strings stay exact; float is not used.

export type LiveBasis = {
  sizingEquityUsd?: string;
  dayStartEquityUsd?: string;
  peakEquityUsd?: string;
};

type Dec = { neg: boolean; digits: bigint; scale: number };

function parseDecimal(raw: string): Dec | undefined {
  const text = raw.trim();
  if (!/^-?\d+(\.\d+)?$/.test(text)) return undefined;
  const neg = text.startsWith("-");
  const body = neg ? text.slice(1) : text;
  const [whole, frac = ""] = body.split(".");
  const digits = BigInt(whole + frac);
  if (digits === 0n) return { neg: false, digits: 0n, scale: frac.length };
  return { neg, digits, scale: frac.length };
}

function formatDecimal(dec: Dec): string {
  if (dec.digits === 0n) return "0";
  const sign = dec.neg ? "-" : "";
  const raw = dec.digits.toString().padStart(dec.scale + 1, "0");
  if (dec.scale === 0) return sign + raw;
  const cut = raw.length - dec.scale;
  const whole = raw.slice(0, cut);
  const frac = raw.slice(cut).replace(/0+$/, "");
  return frac === "" ? sign + whole : `${sign}${whole}.${frac}`;
}

export function multiplyDecimal(a: string, b: string): string | undefined {
  const left = parseDecimal(a);
  const right = parseDecimal(b);
  if (left === undefined || right === undefined) return undefined;
  const digits = left.digits * right.digits;
  return formatDecimal({
    neg: left.neg !== right.neg && digits !== 0n,
    digits,
    scale: left.scale + right.scale,
  });
}

// Order of two decimals: negative, zero or positive, as a sort comparator. Not a decimal → undefined.
export function compareDecimal(a: string, b: string): number | undefined {
  const left = parseDecimal(a);
  const right = parseDecimal(b);
  if (left === undefined || right === undefined) return undefined;
  const scale = Math.max(left.scale, right.scale);
  const signed = (dec: Dec) => (dec.neg ? -1n : 1n) * dec.digits * 10n ** BigInt(scale - dec.scale);
  const difference = signed(left) - signed(right);
  return difference === 0n ? 0 : difference < 0n ? -1 : 1;
}

function subtractDecimal(a: string, b: string): string | undefined {
  const left = parseDecimal(a);
  const right = parseDecimal(b);
  if (left === undefined || right === undefined || left.neg || right.neg) return undefined;
  const scale = Math.max(left.scale, right.scale);
  const leftDigits = left.digits * 10n ** BigInt(scale - left.scale);
  const rightDigits = right.digits * 10n ** BigInt(scale - right.scale);
  if (leftDigits < rightDigits) return undefined;
  return formatDecimal({ neg: false, digits: leftDigits - rightDigits, scale });
}

// Illustration input for sizing lines: min(wallet, equity), the same pair the engine uses.
// Not a position size.
export function smallerDecimal(a: string, b: string): string | undefined {
  const left = parseDecimal(a);
  const right = parseDecimal(b);
  if (left === undefined || right === undefined || left.neg || right.neg) return undefined;
  const scale = Math.max(left.scale, right.scale);
  const leftDigits = left.digits * 10n ** BigInt(scale - left.scale);
  const rightDigits = right.digits * 10n ** BigInt(scale - right.scale);
  return formatDecimal(leftDigits <= rightDigits ? left : right);
}

function positive(raw: string | undefined): string | undefined {
  if (raw === undefined) return undefined;
  const dec = parseDecimal(raw);
  if (dec === undefined || dec.neg || dec.digits === 0n) return undefined;
  return formatDecimal(dec);
}

function whole(raw: string | undefined): string | undefined {
  if (raw === undefined) return undefined;
  const dec = parseDecimal(raw);
  if (dec === undefined || dec.neg || dec.scale !== 0 || dec.digits < 1n) return undefined;
  return dec.digits.toString();
}

function moneyLine(basis: string | undefined, value: string | undefined): { base: string; product: string } | undefined {
  const base = positive(basis);
  const factor = positive(value);
  if (base === undefined || factor === undefined) return undefined;
  const product = multiplyDecimal(base, factor);
  if (product === undefined) return undefined;
  return { base, product };
}

function floorLine(
  basis: string | undefined,
  value: string | undefined,
): { base: string; loss: string; floor: string } | undefined {
  const parts = moneyLine(basis, value);
  if (parts === undefined) return undefined;
  const floor = subtractDecimal(parts.base, parts.product);
  if (floor === undefined) return undefined;
  return { base: parts.base, loss: parts.product, floor };
}

function fundingOff(value: string | undefined): boolean {
  if (value === undefined) return false;
  const text = value.trim().toLowerCase();
  return text === "" || text === "null";
}

// `value === undefined` means the screen did not pass a current number: no line.
// An empty string is a current value (funding check off).
export function formatLiveRisk(id: string, value: string | undefined, basis?: LiveBasis): string | undefined {
  if (value === undefined) return undefined;

  switch (id) {
    case "risk.risk_per_trade_pct": {
      const parts = moneyLine(basis?.sizingEquityUsd, value);
      if (parts === undefined) return undefined;
      return `За капіталом для розміру ${parts.base} USDT стеля збитку на стопі — ${parts.product} USDT. Це не розмір ордера: його рахує Risk Engine.`;
    }
    case "risk.daily_loss_limit_pct": {
      const parts = floorLine(basis?.dayStartEquityUsd, value);
      if (parts === undefined) return undefined;
      return `Від капіталу на 00:00 UTC ${parts.base} USDT збиток ${parts.loss} USDT зупиняє нові входи: коли повний капітал ${parts.floor} USDT або нижче.`;
    }
    case "risk.max_drawdown_pct": {
      const parts = floorLine(basis?.peakEquityUsd, value);
      if (parts === undefined) return undefined;
      return `Від піку ${parts.base} USDT ця просадка зупиняє акаунт, коли повний капітал ${parts.floor} USDT або нижче.`;
    }
    case "risk.max_total_exposure_pct": {
      const parts = moneyLine(basis?.sizingEquityUsd, value);
      if (parts === undefined) return undefined;
      return `За капіталом для розміру ${parts.base} USDT сумарний номінал не більший за ${parts.product} USDT.`;
    }
    case "risk.max_leverage": {
      const parts = moneyLine(basis?.sizingEquityUsd, value);
      if (parts === undefined) return undefined;
      return `За капіталом для розміру ${parts.base} USDT номінал із цього плеча не більший за ${parts.product} USDT.`;
    }
    case "risk.max_slippage_bps": {
      const bps = positive(value);
      if (bps === undefined) return undefined;
      const percent = multiplyDecimal(bps, "0.01");
      if (percent === undefined) return undefined;
      return `${bps} базисних пунктів — це ${percent}% ціни. Відхилення строго більше за це скасовує вхід; рівно стільки ще проходить.`;
    }
    case "risk.max_funding_rate_abs": {
      if (fundingOff(value)) {
        return "Перевірку вимкнено: ставка фінансування вхід не блокує.";
      }
      const rate = positive(value);
      if (rate === undefined) return undefined;
      const percent = multiplyDecimal(rate, "100");
      if (percent === undefined) return undefined;
      return `${rate} — це ${percent}% номіналу за один інтервал. Рівно стільки ще дозволяє вхід проти вас; вище — ні.`;
    }
    case "risk.min_equity_usd": {
      const amount = positive(value);
      if (amount === undefined) return undefined;
      return `Нижче за ${amount} USDT нові входи заборонені. Рівно ${amount} USDT ще дозволено.`;
    }
    case "risk.max_notional_per_symbol_usd": {
      const amount = positive(value);
      if (amount === undefined) return undefined;
      return `Номінал однієї позиції на символ не більший за ${amount} USDT.`;
    }
    case "risk.max_open_positions": {
      const count = whole(value);
      if (count === undefined) return undefined;
      return `Новий вхід не пройде, коли на акаунті вже ${count} відкритих позицій або більше.`;
    }
    case "risk.max_trades_per_day": {
      const count = whole(value);
      if (count === undefined) return undefined;
      return `Після ${count} угод за добу UTC наступна не відкриється.`;
    }
    case "risk.max_consecutive_losses": {
      const count = whole(value);
      if (count === undefined) return undefined;
      return `Після ${count} збиткових угод підряд почнеться пауза в барах.`;
    }
    case "risk.cooldown_bars": {
      const count = whole(value);
      if (count === undefined) return undefined;
      return `Пауза триває ${count} барів після збитку. Поки минуло менше ніж ${count}, нового входу немає.`;
    }
    case "risk.min_liq_distance_sl_multiple": {
      const multiple = positive(value);
      if (multiple === undefined) return undefined;
      return `Ціна ліквідації має бути щонайменше у ${multiple} разів далі від входу, ніж стоп.`;
    }
    default:
      return undefined;
  }
}
