// Help ids required by TZ §16A.3. Screens in T6.7–T6.10 reuse these ids.
// Statuses that would collide (OPEN on an order and a position) are prefixed.
// status.PAUSED, status.SUBMISSION_UNKNOWN and status.ENTRY_FILLED_UNPROTECTED
// stay flat: they are the names already used in the spec examples.

export type HelpSection = {
  title: string;
  ids: readonly string[];
};

export const HELP_SECTIONS: readonly HelpSection[] = [
  {
    title: "Risk Engine",
    ids: [
      "risk.cooldown_bars",
      "risk.daily_loss_limit_pct",
      "risk.max_consecutive_losses",
      "risk.max_drawdown_pct",
      "risk.max_funding_rate_abs",
      "risk.max_leverage",
      "risk.max_notional_per_symbol_usd",
      "risk.max_open_positions",
      "risk.max_slippage_bps",
      "risk.max_total_exposure_pct",
      "risk.max_trades_per_day",
      "risk.min_equity_usd",
      "risk.min_liq_distance_sl_multiple",
      "risk.risk_per_trade_pct",
    ],
  },
  {
    title: "Налаштування бота",
    ids: ["bot.symbol", "bot.timeframe", "bot.mode", "bot.model", "bot.max_hold_bars"],
  },
  {
    title: "ML Studio",
    ids: [
      "ml.tp_atr_mult",
      "ml.sl_atr_mult",
      "ml.horizon_bars",
      "ml.primary_strategy",
      "ml.optuna_ranges",
      "ml.trial_count",
      "ml.min_edge",
      "ml.min_confidence",
      "ml.corridor",
      "ml.holdout_openings",
    ],
  },
  {
    title: "Метрики",
    ids: [
      "metric.profit_factor",
      "metric.drawdown",
      "metric.sharpe",
      "metric.hit_rate",
      "metric.probability",
      "metric.ev",
      "metric.r",
      "metric.dsr",
      "metric.pbo",
      "metric.psi",
    ],
  },
  {
    title: "Статуси бота",
    ids: [
      "status.STOPPED",
      "status.STARTING",
      "status.RUNNING",
      "status.PAUSED",
      "status.RECONCILING",
      "status.ERROR",
      "status.EMERGENCY_STOP",
    ],
  },
  {
    title: "Причини паузи",
    ids: [
      "status.pause.DAILY_LOSS",
      "status.pause.COOLDOWN",
      "status.pause.DATA_GAP",
      "status.pause.INSTRUMENT_NOT_TRADING",
      "status.pause.MODEL_SWAP",
      "status.pause.DRIFT",
      "status.pause.MODEL_UNDERPERFORMS",
      "status.pause.UNKNOWN_POSITION",
      "status.pause.FOREIGN_HOST_ORDERS",
      "status.pause.LEVERAGE_MISMATCH",
      "status.pause.MANUAL",
    ],
  },
  {
    title: "Статуси ордера",
    ids: [
      "status.order.CREATED",
      "status.order.SUBMITTING",
      "status.SUBMISSION_UNKNOWN",
      "status.order.OPEN",
      "status.order.PARTIALLY_FILLED",
      "status.order.FILLED",
      "status.order.PENDING_CANCEL",
      "status.order.CANCELED",
      "status.order.REJECTED",
      "status.order.EXPIRED",
    ],
  },
  {
    title: "Статуси позиції",
    ids: [
      "status.position.OPEN",
      "status.position.CLOSED",
      "status.position.CLOSED_EXTERNALLY",
      "status.protection.PROTECTED",
      "status.ENTRY_FILLED_UNPROTECTED",
    ],
  },
  {
    title: "Risk Engine і модель",
    ids: [
      "status.risk.NORMAL",
      "status.risk.RESTRICTED",
      "status.risk.HALTED",
      "status.model.TRAINED",
      "status.model.CANDIDATE",
      "status.model.APPROVED",
      "status.model.RETIRED",
    ],
  },
  {
    title: "Ключі API",
    ids: [
      "keys.check",
      "keys.rights",
      "keys.no_withdraw",
      "keys.replace",
      "keys.result.OK",
      "keys.result.WITHDRAW_ENABLED",
      "keys.result.KEY_MISSING",
      "keys.result.UNVERIFIABLE",
      "keys.result.KEY_INVALID",
      "keys.result.READ_ONLY",
      "keys.result.CHECK_FAILED",
    ],
  },
  {
    title: "Небезпечні дії",
    ids: [
      "action.start_live",
      "action.emergency_stop",
      "action.stop_all",
      "action.exit_emergency_stop",
      "action.loosen_limits",
    ],
  },
  {
    title: "Графік",
    ids: ["chart.trade", "chart.sl", "chart.tp", "chart.entry"],
  },
];

export const REQUIRED_HELP_IDS: readonly string[] = HELP_SECTIONS.flatMap((section) => section.ids);
