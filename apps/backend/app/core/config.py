"""Конфігурація бекенду з `.env` у корені репозиторію (ТЗ §14).

Правила:
- кожне поле `Settings` має рядок у `.env.example` (без значення) — це перевіряє `tests/test_env_example.py`;
- секрети — лише `SecretStr` (у `repr`/`str`/дампі вони приховані; логер додатково маскує їхні значення,
  `core/logging.py`);
- значення за замовчуванням консервативні, межі задані тут (`Field`), а документація посилається на них;
- `Settings` незмінний після створення (`frozen`).
"""

from __future__ import annotations

import hmac
import re
from collections.abc import Mapping
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Final, Literal
from urllib.parse import urlsplit

from pydantic import (
    BaseModel,
    Field,
    SecretBytes,
    SecretStr,
    ValidationInfo,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict
from sqlalchemy.engine import URL

from app.core.clock import CLOCK_DRIFT_LIMIT_MS
from app.core.db import SYMBOL_RE
from app.exchange.rate_limit import (
    DEFAULT_SHARE_COLLECTOR_PCT,
    DEFAULT_SHARE_TRADING_PCT,
    DEFAULT_SHARE_WORKER_PCT,
)

# app/core/config.py -> core -> app -> backend -> apps -> корінь репозиторію
REPO_ROOT = Path(__file__).resolve().parents[4]
ENV_FILE = REPO_ROOT / ".env"

LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
TEST_DB_SUFFIX = "_test"
# Роль БД, від якої працює застосунок (T0.14, рішення 0069). Не конфігурується: ту саму назву створює міграція 0023.
APP_DB_ROLE: Final = "ctb_app"

LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR"]

# Локальний API слухає лише цю адресу (ТЗ §14, AGENTS.md, інваріант 13); не конфігурується.
API_BIND_HOST: Final = "127.0.0.1"
# Bearer-токен UI: не коротший за 32 символи, алфавіт token68 (RFC 6750) — без пробілів і лапок у заголовку.
API_TOKEN_MIN_LEN: Final = 32
# Захист від очевидно слабких значень (`aaaa…`, `1212…`): згенерований токен має десятки різних символів.
API_TOKEN_MIN_DISTINCT: Final = 10
# Верхня межа `CONFIRM_TOKEN`: довший токен не пройде межу заголовка `X-Confirm-Token` (`app/api/confirm.py`), і кожне
# підтвердження отримало б 422 — краще відмовити на старті з поясненням (рев'ю T6.2).
CONFIRM_TOKEN_MAX_LEN: Final = 512
_API_TOKEN_RE: Final = re.compile(r"[A-Za-z0-9._~+/-]+=*")
# Origin UI: лише loopback, явний порт без провідних нулів, без шляху (так його надсилає браузер).
_LOOPBACK_ORIGIN_RE: Final = re.compile(r"(?:http|https)://(?:127\.0\.0\.1|localhost|\[::1\]):[1-9][0-9]{0,4}")

_MIB = 1024 * 1024
# 1 година в мс — крок свічок backfill (ТЗ §4.4). Має збігатися з `Timeframe.H1.duration_ms` (тест).
H1_MS: Final = 3_600_000
# ТЗ §5А.6: фіксований список за ліквідністю на початок історії, 5–8 символів. Торговий символ на старті — BTC.
DEFAULT_TRADING_SYMBOL: Final = "BTC/USDT:USDT"
DEFAULT_RESEARCH_SYMBOLS: Final = (
    "BTC/USDT:USDT",
    "ETH/USDT:USDT",
    "SOL/USDT:USDT",
    "XRP/USDT:USDT",
    "BNB/USDT:USDT",
    "DOGE/USDT:USDT",
    "ADA/USDT:USDT",
    "LTC/USDT:USDT",
)
RESEARCH_SYMBOLS_MIN: Final = 5
RESEARCH_SYMBOLS_MAX: Final = 8
# 2020-01-01T00:00:00Z — раніше за лістинг USDT-perpetual Bybit backfill не ходить.
DEFAULT_BACKFILL_START_MS: Final = 1_577_836_800_000
DEFAULT_BACKFILL_INTERVAL_S: Final = 600
DAY_MS: Final = 86_400_000
# 2021-08-21T00:00:00Z — початок архіву угод для потоку ордерів (рішення 0060, T2.26): навчальний діапазон з
# 2021-10-15 мінус прогрів фіч `FEATURE_LOOKBACK_BARS` (1300 год → 2021-08-21 20:00), вирівняно вниз до доби.
DEFAULT_ORDER_FLOW_START_MS: Final = 1_629_504_000_000
# Скільки діб архіву качати одночасно: CDN дає ~3 МБ/с на з'єднання (замір T2.26, 2026-12-12), з'єднання складаються.
DEFAULT_ORDER_FLOW_PARALLEL_DAYS: Final = 4
ORDER_FLOW_PARALLEL_DAYS_MAX: Final = 8
BACKFILL_INTERVAL_MIN_S: Final = 60
BACKFILL_INTERVAL_MAX_S: Final = 86_400
# recvWindow приватних запитів Bybit (ТЗ §4.3). Біржа приймає запит, лише коли
# `server_time − recv_window ≤ timestamp < server_time + 1000` (документація v5, 2026-10-30), default біржі — 5000.
# Нижня межа: годинник може відставати від біржі до `CLOCK_DRIFT_LIMIT_MS` (більше — блок нових входів, а SL і
# закриття проходять, доки відставання разом із передачею менше за вікно), плюс стільки ж на передачу запиту.
# Годинник, що випереджає біржу приблизно на 1 с і більше, ламає всі приватні запити незалежно від вікна (відкрите
# питання до ТЗ §4.3, docs/ai/tasks/T1.6.md). Верхня: довше вікно лише дозволяє біржі виконати запит, що застряг у
# мережі, — вхід за застарілою ціною, і пізніше стає надійним «не знайдено» при розв'язанні `SUBMISSION_UNKNOWN` (T3.3).
DEFAULT_RECV_WINDOW_MS: Final = 5_000
RECV_WINDOW_MIN_MS: Final = 2 * CLOCK_DRIFT_LIMIT_MS
RECV_WINDOW_MAX_MS: Final = 10_000
# Ескалація невизначеного ордера (ТЗ §7.2 крок 6: за замовчуванням 60 с). Нижня межа — щоб три перевірки по 2–3 с
# і вікно `recv_window + 1 с + FINAL_CHECK_MARGIN_MS` вкладались до ескалації; верхня — щоб невизначеність не
# тягнулась десять хвилин.
DEFAULT_UNKNOWN_ESCALATION_S: Final = 60
UNKNOWN_ESCALATION_MIN_S: Final = 30
UNKNOWN_ESCALATION_MAX_S: Final = 600
# «Тиша» приватного WS (ТЗ §11.2 п. 1: за замовчуванням 30 с): жодного кадру довше — потік втрачено, боти акаунта в
# `RECONCILING`. Та сама ознака — для публічного WS свічок (T5.2): потік втрачено, свічку закриває REST-резерв.
# Ping — кожні `min(20 с, ws_stale_s / 2)`. Нижня межа — щоб ping встигав двічі за вікно і коротка
# пауза мережі не давала звірку щохвилини; верхня — щоб розрив не лишався непоміченим понад дві хвилини.
DEFAULT_WS_STALE_S: Final = 30
WS_STALE_MIN_S: Final = 10
WS_STALE_MAX_S: Final = 120
# Тайм-аут входу (ТЗ §7.1, §9.3 — без числа; рішення власника 2026-11-27, `docs/architecture/b2-bot.md` §6 і §14):
# залишок вхідного ордера, що не виконався за стільки секунд від `OPEN`, скасовується через `PENDING_CANCEL` (не
# локальний `EXPIRED`, рішення 0027). Нижня межа — щоб market на тонкому стакані не скасовувався раніше, ніж біржа
# встигне звіт; верхня — щоб вхід не жив довше хвилини від рішення.
DEFAULT_ENTRY_TIMEOUT_S: Final = 30
ENTRY_TIMEOUT_MIN_S: Final = 5
ENTRY_TIMEOUT_MAX_S: Final = 60
# Періодична REST-звірка акаунта (ТЗ §11.2: кожні 15–30 с, налаштовується; документ блоку Б1, розділ 9; T4.5).
DEFAULT_RECONCILE_INTERVAL_S: Final = 20
RECONCILE_INTERVAL_MIN_S: Final = 15
RECONCILE_INTERVAL_MAX_S: Final = 30
# Звірка не вдається довше — CRITICAL (ТЗ §11.2 п. 5: 60 с за замовчуванням; межі — власник, 2026-11-25). Нижня межа —
# півтора інтервали звірки, верхня — щоб невдала звірка не лишалась без сповіщення понад 10 хвилин.
DEFAULT_RECONCILE_ESCALATION_S: Final = 60
RECONCILE_ESCALATION_MIN_S: Final = 30
RECONCILE_ESCALATION_MAX_S: Final = 600
# RiskGate, ТЗ §8.4 п. 6 (документ блоку Б1, розділ 9; значення затвердив власник 2026-11-18). Остання успішна звірка
# акаунта старша — нових входів немає. Нижня межа — 2 × найбільший `reconcile_interval_s` ТЗ §11.2 (20 с за
# замовчуванням): один пропущений цикл звірки не блокує входи; перехресна перевірка з самим `reconcile_interval_s` —
# валідатор `Settings` (T4.5). Верхня — щоб вхід не йшов на звірці, старшій за 10 хвилин.
DEFAULT_MAX_RECONCILE_AGE_S: Final = 60
MAX_RECONCILE_AGE_MIN_S: Final = 40
MAX_RECONCILE_AGE_MAX_S: Final = 600
# Найстаріший узгоджений знімок капіталу, з якого RiskGate бере пік і початок дня (T3.4: знімок щохвилини). 180 с —
# три інтервали; нижня межа — два, верхня — 15 хвилин (довше — «останній відомий пік» уже не про цей рахунок).
DEFAULT_EQUITY_SNAPSHOT_MAX_AGE_S: Final = 180
EQUITY_SNAPSHOT_MAX_AGE_MIN_S: Final = 120
EQUITY_SNAPSHOT_MAX_AGE_MAX_S: Final = 900
# Position Protection Manager, ТЗ §9.2, §9.4 (документ блоку Б1, розділ 9; значення затвердив власник 2026-11-18, межі —
# 2026-11-23, T4.3). `protection_timeout_s` — найдовше життя позиції без підтвердженого біржового SL від першого fill:
# нижня межа — щоб уклалися читання позиції, до 3 повторів SL і відправка закриття; верхня — 30 с (довше — це вже не
# «захист», а ставка без стопу). `protection_retry_s` — пауза між повторами захисту поза цим вікном (рух/відновлення SL,
# повтор примусового закриття).
DEFAULT_PROTECTION_TIMEOUT_S: Final = 5
PROTECTION_TIMEOUT_MIN_S: Final = 3
PROTECTION_TIMEOUT_MAX_S: Final = 30
DEFAULT_PROTECTION_RETRY_S: Final = 5
PROTECTION_RETRY_MIN_S: Final = 1
PROTECTION_RETRY_MAX_S: Final = 60
# Emergency Stop акаунта, ТЗ §10.3–§10.4 (документ блоку Б1, розділ 9; T4.6). `emergency_max_attempts` — скільки разів
# поспіль крок 3 закриває позицію символу ордером market, поки верифікація (крок 4) бачить ненульовий розмір; далі —
# CRITICAL, limit IOC і market по черзі (рішення 0083), цикл не зупиняється (за замовчуванням 5 — власник, 2026-11-18).
# `emergency_alert_interval_s` — як часто нагадувати CRITICAL (лог і Telegram), поки запуск не досяг цілі (300 с —
# власник, 2026-11-18). Межі (агент,
# затверджено з планом T4.6 2026-11-26): спроб 1 … 20 — менше за одну не буває, більше 20 market-спроб поспіль лише
# відкладає IOC; нагадування 60 … 3600 с — частіше заглушує інші сповіщення, рідше година без нагадування.
DEFAULT_EMERGENCY_MAX_ATTEMPTS: Final = 5
EMERGENCY_MAX_ATTEMPTS_MIN: Final = 1
EMERGENCY_MAX_ATTEMPTS_MAX: Final = 20
DEFAULT_EMERGENCY_ALERT_INTERVAL_S: Final = 300
EMERGENCY_ALERT_INTERVAL_MIN_S: Final = 60
EMERGENCY_ALERT_INTERVAL_MAX_S: Final = 3600
# Ціна агресивного limit IOC кроку 4, коли market-закриття не вдається (ТЗ §10.3 п. 4; рішення власника 2026-11-26):
# закриття лонга — bid × (1 − X / 100), шорта — ask × (1 + X / 100), до `tickSize`. 0,5 … 5 %: менше — IOC може не
# дістати жодної заявки в швидкому ринку, більше — зайве прослизання (межа ціни біржі — TODO(verify-bybit), T4.6 2/3).
DEFAULT_EMERGENCY_IOC_SLIPPAGE_PCT: Final = Decimal("1")
EMERGENCY_IOC_SLIPPAGE_MIN_PCT: Final = Decimal("0.5")
EMERGENCY_IOC_SLIPPAGE_MAX_PCT: Final = Decimal("5")
# Telegram-сповіщення (ТЗ §12, T5.6). `critical_repeat_s` — як часто повторюється CRITICAL, доки стан триває і доки не
# натиснуто «Підтвердити» (300 с — ТЗ §12). Межі (агент, затверджено з планом T5.6 2026-12-03): 60 … 3600 с — частіше
# заглушує інші сповіщення, рідше година без нагадування. Токен BotFather — `<id бота>:<ключ>` і входить у шлях URL
# Bot API, тому зайві символи не проходять. `chat_id` — лише числовий: за ним приймаються вхідні команди (T5.6 3/3).
DEFAULT_CRITICAL_REPEAT_S: Final = 300
CRITICAL_REPEAT_MIN_S: Final = 60
CRITICAL_REPEAT_MAX_S: Final = 3600
_TELEGRAM_TOKEN_RE: Final = re.compile(r"[0-9]{5,20}:[A-Za-z0-9_-]{30,100}")
_TELEGRAM_CHAT_ID_RE: Final = re.compile(r"-?[1-9][0-9]{0,19}")
_SYMBOL: Final = re.compile(SYMBOL_RE)
# URL dead-man's switch (T5.7) іде в зовнішній сервіс і є секретом: лише https, без логіна в URL.
_HEARTBEAT_URL_MAX_LEN: Final = 500
# HOST_ID комп'ютера (ТЗ §6.4): той самий формат, що CHECK `allowed_host_id_format` у `exchange_accounts`.
HOST_ID_RE: Final = re.compile(r"[a-z0-9]{2}")


def _is_heartbeat_url(url: str) -> bool:
    if len(url) > _HEARTBEAT_URL_MAX_LEN or any(ch.isspace() or not ch.isprintable() for ch in url):
        return False
    try:
        parts = urlsplit(url)
        port = parts.port  # `ValueError` — порт поза 0 … 65535 чи не число
    except ValueError:
        return False
    if parts.scheme != "https" or not parts.hostname or parts.fragment or port == 0:
        return False
    return parts.username is None and parts.password is None


class Settings(BaseSettings):
    """Налаштування процесу. Ім'я змінної оточення = назва поля у верхньому регістрі."""

    model_config = SettingsConfigDict(
        env_file=ENV_FILE,
        env_file_encoding="utf-8",
        env_prefix="",
        case_sensitive=False,
        # Порожнє значення (`LOG_LEVEL=` як у .env.example) означає «взяти default», а не помилку.
        env_ignore_empty=True,
        # У `.env` лежать і змінні інших процесів/задач (ключі біржі, T3.6).
        extra="ignore",
        frozen=True,
        validate_default=True,
        # Settings створюється до configure_logging: текст ValidationError не повинен містити введене значення.
        hide_input_in_errors=True,
    )

    # --- Логування (core/logging.py, ТЗ §12) ---
    log_level: LogLevel = "INFO"
    # Тека логів; відносний шлях рахується від кореня репозиторію. Кожен процес пише у власну підтеку.
    log_dir: Path = REPO_ROOT / "logs"
    # Розмір одного файла до ротації, байти (1 MiB … 1 GiB).
    log_max_bytes: Annotated[int, Field(ge=_MIB, le=1024 * _MIB)] = 50 * _MIB
    # Скільки ротованих копій зберігати на кожен файл (1 … 100).
    log_backup_count: Annotated[int, Field(ge=1, le=100)] = 10
    # Дублювати логи в stderr (JSON). Під launchd/systemd можна вимкнути, щоб stderr-файл не ріс без ротації.
    log_console: bool = True

    # --- База даних (docker-compose.yml, T0.2; DSN — `database_url()`, T0.4). ---
    # Лише loopback (AGENTS.md, інваріант 13): БД працює на тому ж комп'ютері, що й бекенд.
    postgres_host: str = "127.0.0.1"
    # Порт БД (1 … 65535).
    postgres_port: Annotated[int, Field(ge=1, le=65535)] = 5432
    postgres_db: str = "ctb"
    # Власник БД (superuser контейнера): лише міграції (`migrations/env.py`) і резервні копії (`jobs/backup.py`).
    postgres_user: str = "ctb"
    postgres_password: SecretStr | None = None
    # Пароль ролі застосунку `ctb_app` (T0.14, рішення 0069): від неї працюють усі процеси й CLI. Порожньо — вони не
    # стартують (код 15). У БД його ставить `infra/db/init/02-app-role.sh`.
    postgres_app_password: SecretStr | None = None
    # Пароль read-only ролі ctb_readonly (MCP `postgres-readonly`); застосовується лише при першій ініціалізації volume.
    postgres_readonly_password: SecretStr | None = None

    # --- Single-instance lock торгового процесу (core/instance_lock.py, ТЗ §6.4, T0.6) ---
    # Скільки секунд при старті повторювати спроби взяти lock (0 … 600; 0 — одна спроба), потім — вихід.
    lock_wait_s: Annotated[int, Field(ge=0, le=600)] = 60

    # --- Локальний API торгового процесу (app/api, ТЗ §14, §16, T0.7). Адреса — лише API_BIND_HOST. ---
    # Порт API (1024 … 65535).
    api_port: Annotated[int, Field(ge=1024, le=65535)] = 8000
    # Bearer-токен UI (≥ API_TOKEN_MIN_LEN символів token68). Без нього торговий процес не стартує.
    api_token: SecretStr | None = None
    # Origins UI, яким дозволено звертатися до API (перевірка `Origin` і CORS); у `.env` — через кому.
    api_allowed_origins: Annotated[tuple[str, ...], NoDecode] = ("http://127.0.0.1:5173",)
    # Токен підтвердження небезпечних дій людиною (T6.2, рішення 0054): ≥ API_TOKEN_MIN_LEN символів token68 і не
    # дорівнює API_TOKEN. Людина вводить його в діалозі підтвердження (заголовок `X-Confirm-Token`), UI його не
    # зберігає. Без нього Live-старт, послаблення ризику, вихід з Emergency Stop та інші такі дії відповідають 503.
    confirm_token: SecretStr | None = None

    # --- Частки спільного IP-ліміту Bybit (app/exchange/rate_limit.py, ТЗ §6.5). Сума трьох — рівно 100. ---
    # Роль процесу тут не задається: `.env` спільний, роль передає точка входу (`RateLimiter.from_settings`).
    # Частка торгового процесу, %: 1 … 98 (за замовчуванням 50).
    rate_limit_share_trading_pct: Annotated[int, Field(ge=1, le=98)] = DEFAULT_SHARE_TRADING_PCT
    # Частка воркера, %: 1 … 98 (за замовчуванням 30).
    rate_limit_share_worker_pct: Annotated[int, Field(ge=1, le=98)] = DEFAULT_SHARE_WORKER_PCT
    # Частка колектора, %: 1 … 98 (за замовчуванням 20).
    rate_limit_share_collector_pct: Annotated[int, Field(ge=1, le=98)] = DEFAULT_SHARE_COLLECTOR_PCT

    # --- Backfill свічок 1h і funding (app/data/backfill.py, ТЗ §4.1, §4.4, T1.4) ---
    # Торговий символ. Свічки качаються і для нього, навіть якщо його немає в `research_symbols`.
    trading_symbol: str = DEFAULT_TRADING_SYMBOL
    # 5–8 USDT-perpetual для навчання (ТЗ §5А.6). У `.env` — через кому, канонічний формат CCXT.
    research_symbols: Annotated[tuple[str, ...], NoDecode] = DEFAULT_RESEARCH_SYMBOLS
    # Початок історії, мс UTC, кратний 1h. Backfill не запитує дані раніше за цю мить.
    backfill_start_ms: Annotated[int, Field(ge=0)] = DEFAULT_BACKFILL_START_MS
    # Перша доба архіву угод для `order_flow_hourly`, мс UTC, кратна добі (рішення 0060, T2.26).
    order_flow_start_ms: Annotated[int, Field(ge=0)] = DEFAULT_ORDER_FLOW_START_MS
    # Скільки діб архіву угод воркер качає й розбирає одночасно (1 … 8, за замовчуванням 4).
    order_flow_parallel_days: Annotated[int, Field(ge=1, le=ORDER_FLOW_PARALLEL_DAYS_MAX)] = (
        DEFAULT_ORDER_FLOW_PARALLEL_DAYS
    )
    # Як часто повторювати інкрементальне докачування, секунди (60 … 86400).
    backfill_interval_s: Annotated[int, Field(ge=BACKFILL_INTERVAL_MIN_S, le=BACKFILL_INTERVAL_MAX_S)] = (
        DEFAULT_BACKFILL_INTERVAL_S
    )

    # --- Час (ТЗ §4.3, T1.6) ---
    # recvWindow приватних запитів Bybit, мс (2000 … 10000): `BybitAdapter(recv_window_ms=...)` → CCXT (T3.2).
    recv_window_ms: Annotated[int, Field(ge=RECV_WINDOW_MIN_MS, le=RECV_WINDOW_MAX_MS)] = DEFAULT_RECV_WINDOW_MS

    # --- Розв'язання `SUBMISSION_UNKNOWN` (ТЗ §7.2, рішення 0028, T3.3) ---
    # Скільки секунд від моменту, коли ордер став невизначеним, біржа може бути недоступною до `ERROR` + CRITICAL
    # (30 … 600).
    unknown_escalation_s: Annotated[int, Field(ge=UNKNOWN_ESCALATION_MIN_S, le=UNKNOWN_ESCALATION_MAX_S)] = (
        DEFAULT_UNKNOWN_ESCALATION_S
    )

    # --- WebSocket Bybit: приватний (ТЗ §11.2, T3.5) і публічний свічок (ТЗ §5.5, T5.2) ---
    # Скільки секунд без жодного кадру потоку означає розрив (10 … 120):
    # `BybitAdapter(ws_stale_ms=ws_stale_s * 1000)` — для обох потоків адаптера.
    ws_stale_s: Annotated[int, Field(ge=WS_STALE_MIN_S, le=WS_STALE_MAX_S)] = DEFAULT_WS_STALE_S

    # --- Цикл бота (ТЗ §6.3, §7.1, b2 §6, T5.2) ---
    # Скільки секунд від `OPEN` вхідний ордер може лишатися невиконаним (5 … 60); залишок скасовується через
    # `PENDING_CANCEL`, виконаний шматок лишається позицією під SL.
    entry_timeout_s: Annotated[int, Field(ge=ENTRY_TIMEOUT_MIN_S, le=ENTRY_TIMEOUT_MAX_S)] = DEFAULT_ENTRY_TIMEOUT_S

    # --- Періодична звірка (ТЗ §11.2, T4.5) ---
    # Інтервал REST-звірки акаунта, секунди (15 … 30); тригер (розрив WS, `SUBMISSION_UNKNOWN`, аномалія) — одразу.
    reconcile_interval_s: Annotated[int, Field(ge=RECONCILE_INTERVAL_MIN_S, le=RECONCILE_INTERVAL_MAX_S)] = (
        DEFAULT_RECONCILE_INTERVAL_S
    )
    # Звірка акаунта не вдається довше стількох секунд — CRITICAL (30 … 600). Нові входи заблоковані весь цей час.
    reconcile_escalation_s: Annotated[int, Field(ge=RECONCILE_ESCALATION_MIN_S, le=RECONCILE_ESCALATION_MAX_S)] = (
        DEFAULT_RECONCILE_ESCALATION_S
    )

    # --- RiskGate (ТЗ §8.4 п. 6, T4.1) ---
    # Скільки секунд після останньої успішної звірки акаунта ще дозволені нові входи (40 … 600).
    max_reconcile_age_s: Annotated[int, Field(ge=MAX_RECONCILE_AGE_MIN_S, le=MAX_RECONCILE_AGE_MAX_S)] = (
        DEFAULT_MAX_RECONCILE_AGE_S
    )
    # Найстаріший знімок капіталу (пік, початок дня), з яким ще дозволені нові входи, секунди (120 … 900).
    equity_snapshot_max_age_s: Annotated[
        int, Field(ge=EQUITY_SNAPSHOT_MAX_AGE_MIN_S, le=EQUITY_SNAPSHOT_MAX_AGE_MAX_S)
    ] = DEFAULT_EQUITY_SNAPSHOT_MAX_AGE_S

    # --- Position Protection Manager (ТЗ §9.2, §9.4, T4.3) ---
    # Позиція без підтвердженого біржового SL живе не довше стільки секунд від першого fill (3 … 30): далі —
    # примусове закриття `reduceOnly` market, бот `ERROR`.
    protection_timeout_s: Annotated[int, Field(ge=PROTECTION_TIMEOUT_MIN_S, le=PROTECTION_TIMEOUT_MAX_S)] = (
        DEFAULT_PROTECTION_TIMEOUT_S
    )
    # Пауза між повторами захисту, секунди (1 … 60): відновлення/рух SL, поки не підтверджено, і повтор примусового
    # закриття новим ордером.
    protection_retry_s: Annotated[int, Field(ge=PROTECTION_RETRY_MIN_S, le=PROTECTION_RETRY_MAX_S)] = (
        DEFAULT_PROTECTION_RETRY_S
    )

    # --- Emergency Stop (ТЗ §10.3–§10.4, T4.6) ---
    # Скільки market-закриттів поспіль (крок 3) до переходу на агресивний limit IOC і CRITICAL (1 … 20).
    emergency_max_attempts: Annotated[int, Field(ge=EMERGENCY_MAX_ATTEMPTS_MIN, le=EMERGENCY_MAX_ATTEMPTS_MAX)] = (
        DEFAULT_EMERGENCY_MAX_ATTEMPTS
    )
    # Як часто, секунди, нагадувати CRITICAL, поки Emergency Stop не досяг цілі (60 … 3600).
    emergency_alert_interval_s: Annotated[
        int, Field(ge=EMERGENCY_ALERT_INTERVAL_MIN_S, le=EMERGENCY_ALERT_INTERVAL_MAX_S)
    ] = DEFAULT_EMERGENCY_ALERT_INTERVAL_S
    # Наскільки, %, ціна limit IOC гірша за найкращу протилежну ціну стакану (0,5 … 5).
    emergency_ioc_slippage_pct: Annotated[
        Decimal,
        Field(ge=EMERGENCY_IOC_SLIPPAGE_MIN_PCT, le=EMERGENCY_IOC_SLIPPAGE_MAX_PCT, allow_inf_nan=False),
    ] = DEFAULT_EMERGENCY_IOC_SLIPPAGE_PCT

    # --- Telegram-сповіщення (ТЗ §12, T5.6) ---
    # Токен бота від BotFather і числовий id вашого чату; задаються лише разом. Без них сповіщення не надсилаються
    # (торгівля, захист і логи працюють як є).
    telegram_bot_token: SecretStr | None = None
    telegram_chat_id: str | None = None
    # Як часто, секунди, повторювати непідтверджене CRITICAL-сповіщення, доки стан триває (60 … 3600).
    critical_repeat_s: Annotated[int, Field(ge=CRITICAL_REPEAT_MIN_S, le=CRITICAL_REPEAT_MAX_S)] = (
        DEFAULT_CRITICAL_REPEAT_S
    )

    # --- Dead-man's switch (ТЗ §12, T5.7) ---
    # https-URL перевірки на зовнішньому сервісі (напр. ping URL Healthchecks.io) — секрет. Порожньо — heartbeat не
    # надсилається (торгівля, захист і сповіщення працюють як є). Заданий — ознака релізного комп'ютера: лише там
    # акаунти іншого `HOST_ID` (Demo/Testnet) дають сповіщення `no_own_accounts`; без нього свій Live-акаунт дає
    # `live_account_without_heartbeat` на кожному старті (T5.17, рішення 0062).
    heartbeat_url: SecretStr | None = None

    # --- Резервні копії БД (app/jobs/backup.py, ТЗ §12.2, T5.9) ---
    # Абсолютний шлях до наявної теки на іншому диску, ніж БД (напр. /Volumes/Backup/ctb). Копії — у підтеці
    # `<POSTGRES_DB>`, дамп разом з архівом `models/`. Порожньо — `python -m app.jobs.backup` відмовляє (торгівлю це не
    # зачіпає); торговий процес нагадує про це, лише якщо задано `HEARTBEAT_URL` або live-ключ (T5.21).
    backup_dir: Path | None = None
    # Дозволити теку копій на тому самому диску, що репозиторій, домашня тека чи дані Docker (ТЗ §12.2 — інший диск;
    # тимчасовий виняток — рішення 0050). Від відмови диска такі копії не захищають.
    backup_allow_same_disk: bool = False

    # --- Комп'ютер (ТЗ §6.4, T3.6) ---
    # HOST_ID: 2 символи [a-z0-9], унікальний для кожного комп'ютера; входить у кожен clientOrderId. Без нього
    # торговий процес не стартує; акаунт з іншим `allowed_host_id` цей комп'ютер не торгує.
    host_id: str | None = None

    # --- Ключі Bybit (ТЗ §14, рішення 0002, 0032): лише право торгівлі, БЕЗ права виводу ---
    # Набір `BYBIT_<MODE>` належить акаунту з тим самим режимом (`exchange_accounts.env_key_set`); дозволи кожного
    # ключа перевіряються при старті торгового процесу (`app/exchange/accounts.py`). Testnet-ключ читає й
    # contract-набір `-m testnet`.
    bybit_demo_api_key: SecretStr | None = None
    bybit_demo_api_secret: SecretStr | None = None
    bybit_testnet_api_key: SecretStr | None = None
    bybit_testnet_api_secret: SecretStr | None = None
    bybit_live_api_key: SecretStr | None = None
    bybit_live_api_secret: SecretStr | None = None

    @field_validator("log_dir")
    @classmethod
    def _resolve_log_dir(cls, value: Path) -> Path:
        value = value.expanduser()
        return value if value.is_absolute() else REPO_ROOT / value

    @field_validator("backup_dir")
    @classmethod
    def _backup_dir_absolute(cls, value: Path | None) -> Path | None:
        if value is None:
            return None
        value = value.expanduser()
        if not value.is_absolute():
            raise ValueError("BACKUP_DIR: потрібен абсолютний шлях (тека на іншому диску, ніж БД)")
        return value

    @field_validator("postgres_host")
    @classmethod
    def _loopback_only(cls, value: str) -> str:
        if value not in LOOPBACK_HOSTS:
            raise ValueError(f"POSTGRES_HOST має бути loopback-адресою: {sorted(LOOPBACK_HOSTS)}")
        return value

    @field_validator("postgres_user")
    @classmethod
    def _owner_is_not_the_app_role(cls, value: str) -> str:
        # Роль застосунку в ролі власника повернула б процесам право на `DISABLE TRIGGER`.
        if value == APP_DB_ROLE:
            raise ValueError(f"POSTGRES_USER — власник БД, а не роль застосунку {APP_DB_ROLE}")
        return value

    @field_validator("api_token", "confirm_token")
    @classmethod
    def _strong_api_token(cls, value: SecretStr | None, info: ValidationInfo) -> SecretStr | None:
        if value is None:
            return None
        token = value.get_secret_value()
        if (
            len(token) < API_TOKEN_MIN_LEN
            or _API_TOKEN_RE.fullmatch(token) is None
            or len(set(token)) < API_TOKEN_MIN_DISTINCT
        ):
            # Значення в тексті помилки не повторюється (і `hide_input_in_errors`).
            name = (info.field_name or "api_token").upper()
            raise ValueError(
                f"{name}: щонайменше {API_TOKEN_MIN_LEN} символів [A-Za-z0-9._~+/-] (token68), "
                f"з них ≥ {API_TOKEN_MIN_DISTINCT} різних — згенеруйте: secrets.token_urlsafe(32)"
            )
        if info.field_name == "confirm_token" and len(token) > CONFIRM_TOKEN_MAX_LEN:
            raise ValueError(
                f"CONFIRM_TOKEN: не довше {CONFIRM_TOKEN_MAX_LEN} символів (межа заголовка X-Confirm-Token)"
            )
        return value

    @field_validator("telegram_bot_token")
    @classmethod
    def _telegram_token_format(cls, value: SecretStr | None) -> SecretStr | None:
        if value is not None and _TELEGRAM_TOKEN_RE.fullmatch(value.get_secret_value()) is None:
            raise ValueError("TELEGRAM_BOT_TOKEN: очікується токен BotFather вигляду <id>:<ключ>")
        return value

    @field_validator("telegram_chat_id")
    @classmethod
    def _telegram_chat_id_format(cls, value: str | None) -> str | None:
        if value is not None and _TELEGRAM_CHAT_ID_RE.fullmatch(value) is None:
            raise ValueError("TELEGRAM_CHAT_ID: очікується числовий id чату (у груп — з мінусом)")
        return value

    @field_validator("heartbeat_url")
    @classmethod
    def _heartbeat_url_format(cls, value: SecretStr | None) -> SecretStr | None:
        if value is not None and not _is_heartbeat_url(value.get_secret_value()):
            raise ValueError("HEARTBEAT_URL: очікується https-URL без логіна, пробілів і #, до 500 символів")
        return value

    @field_validator("api_allowed_origins", mode="before")
    @classmethod
    def _split_origins(cls, value: object) -> object:
        if isinstance(value, str):
            return tuple(item.strip() for item in value.split(",") if item.strip())
        return value

    @field_validator("api_allowed_origins")
    @classmethod
    def _loopback_origins(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        origins: list[str] = []
        for origin in value:
            normalized = origin.strip().lower()
            port = normalized.rsplit(":", 1)[-1]
            if _LOOPBACK_ORIGIN_RE.fullmatch(normalized) is None or not 1 <= int(port) <= 65535:
                raise ValueError(
                    "API_ALLOWED_ORIGINS: лише http(s)://127.0.0.1|localhost|[::1]:<порт> без шляху, через кому"
                )
            if normalized not in origins:
                origins.append(normalized)
        return tuple(origins)

    @field_validator("host_id")
    @classmethod
    def _host_id_format(cls, value: str | None) -> str | None:
        if value is not None and HOST_ID_RE.fullmatch(value) is None:
            raise ValueError("HOST_ID: рівно 2 символи [a-z0-9], унікальні для кожного комп'ютера")
        return value

    @field_validator("trading_symbol")
    @classmethod
    def _trading_symbol(cls, value: str) -> str:
        if _SYMBOL.fullmatch(value) is None:
            raise ValueError("TRADING_SYMBOL: канонічний формат CCXT, наприклад BTC/USDT:USDT")
        return value

    @field_validator("research_symbols", mode="before")
    @classmethod
    def _split_research_symbols(cls, value: object) -> object:
        if isinstance(value, str):
            return tuple(part.strip() for part in value.split(",") if part.strip())
        return value

    @field_validator("research_symbols")
    @classmethod
    def _research_symbols(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if not RESEARCH_SYMBOLS_MIN <= len(value) <= RESEARCH_SYMBOLS_MAX:
            raise ValueError(
                f"RESEARCH_SYMBOLS: від {RESEARCH_SYMBOLS_MIN} до {RESEARCH_SYMBOLS_MAX} символів (зараз {len(value)})"
            )
        if len(set(value)) != len(value):
            raise ValueError("RESEARCH_SYMBOLS: дублікати")
        for symbol in value:
            if _SYMBOL.fullmatch(symbol) is None:
                raise ValueError("RESEARCH_SYMBOLS: канонічний формат CCXT, наприклад BTC/USDT:USDT")
        return value

    @field_validator("backfill_start_ms")
    @classmethod
    def _backfill_start_aligned(cls, value: int) -> int:
        if value % H1_MS != 0:
            raise ValueError("BACKFILL_START_MS має бути вирівняний за 1h (кратний 3600000)")
        return value

    @field_validator("order_flow_start_ms")
    @classmethod
    def _order_flow_start_aligned(cls, value: int) -> int:
        if value % DAY_MS != 0:
            raise ValueError("ORDER_FLOW_START_MS має бути початком доби UTC (кратний 86400000)")
        return value

    @model_validator(mode="after")
    def _confirm_token_is_a_second_secret(self) -> Settings:
        # Підтвердження має доводити більше, ніж володіння токеном UI (T6.2, рішення 0054): той самий рядок — ні.
        if (
            self.confirm_token is not None
            and self.api_token is not None
            and hmac.compare_digest(
                self.confirm_token.get_secret_value().encode(), self.api_token.get_secret_value().encode()
            )
        ):
            raise ValueError("CONFIRM_TOKEN має відрізнятися від API_TOKEN")
        return self

    @model_validator(mode="after")
    def _telegram_settings_come_together(self) -> Settings:
        if (self.telegram_bot_token is None) != (self.telegram_chat_id is None):
            raise ValueError("TELEGRAM_BOT_TOKEN і TELEGRAM_CHAT_ID задаються разом (або жодного)")
        return self

    @model_validator(mode="after")
    def _rate_limit_shares_cover_the_ip(self) -> Settings:
        total = (
            self.rate_limit_share_trading_pct + self.rate_limit_share_worker_pct + self.rate_limit_share_collector_pct
        )
        if total != 100:
            raise ValueError(
                "RATE_LIMIT_SHARE_TRADING_PCT, RATE_LIMIT_SHARE_WORKER_PCT і "
                f"RATE_LIMIT_SHARE_COLLECTOR_PCT мають давати в сумі 100 (зараз {total})"
            )
        return self

    @model_validator(mode="after")
    def _reconcile_age_covers_two_intervals(self) -> Settings:
        # Документ блоку Б1, розділ 9: один пропущений прохід звірки не має блокувати входи (`RiskGate` п. 6).
        if self.max_reconcile_age_s < 2 * self.reconcile_interval_s:
            raise ValueError(
                f"MAX_RECONCILE_AGE_S ({self.max_reconcile_age_s}) має бути не менше 2 × RECONCILE_INTERVAL_S "
                f"({2 * self.reconcile_interval_s})"
            )
        return self

    @property
    def postgres_test_db(self) -> str:
        """Окрема БД для integration-тестів (створюється init-скриптом, T0.2)."""
        return f"{self.postgres_db}{TEST_DB_SUFFIX}"

    def database_url(self, *, test: bool = False) -> URL:
        """DSN ролі застосунку `ctb_app` (`postgresql+asyncpg`). У `repr`/`str` пароль прихований (`***`).

        `test=True` — тестова БД `<POSTGRES_DB>_test`. Без `POSTGRES_APP_PASSWORD` — помилка: запасного варіанта «від
        власника» немає, інакше append-only журнали мовчки лишилися б без захисту (рішення 0069).
        """
        if self.postgres_app_password is None:
            raise ValueError("POSTGRES_APP_PASSWORD не задано в .env")
        return self._url(APP_DB_ROLE, self.postgres_app_password, test=test)

    def owner_database_url(self, *, test: bool = False) -> URL:
        """DSN власника БД (superuser). Лише `migrations/env.py` і `jobs/backup.py` (перевіряє `tests/test_config.py`).

        Без `POSTGRES_PASSWORD` — помилка, а не порожній пароль.
        """
        if self.postgres_password is None:
            raise ValueError("POSTGRES_PASSWORD не задано в .env")
        return self._url(self.postgres_user, self.postgres_password, test=test)

    def missing_db_passwords(self) -> tuple[str, ...]:
        """Назви незаданих паролів БД. Для перевірки готовності: самих значень, зокрема пароля власника, не віддає."""
        passwords = {
            "POSTGRES_PASSWORD": self.postgres_password,
            "POSTGRES_READONLY_PASSWORD": self.postgres_readonly_password,
            "POSTGRES_APP_PASSWORD": self.postgres_app_password,
        }
        return tuple(name for name, value in passwords.items() if value is None)

    def _url(self, username: str, password: SecretStr, *, test: bool) -> URL:
        return URL.create(
            drivername="postgresql+asyncpg",
            username=username,
            password=password.get_secret_value(),
            host=self.postgres_host,
            port=self.postgres_port,
            database=self.postgres_test_db if test else self.postgres_db,
        )

    def secret_values(self) -> list[str]:
        """Відкриті значення всіх заданих `SecretStr`/`SecretBytes` — лише для реєстрації в маскері логів.

        Обходить і вкладені моделі та колекції (напр. набір ключів біржі як окрема модель, T3.6).
        """
        values: list[str] = []
        _collect_secrets(self, values, 0)
        return values


def _collect_secrets(value: object, out: list[str], depth: int) -> None:
    if depth > 10:
        return
    if isinstance(value, SecretStr):
        out.append(value.get_secret_value())
    elif isinstance(value, SecretBytes):
        out.append(value.get_secret_value().decode("utf-8", errors="replace"))
    elif isinstance(value, BaseModel):
        for name in type(value).model_fields:
            _collect_secrets(getattr(value, name), out, depth + 1)
    elif isinstance(value, Mapping):
        for item in value.values():
            _collect_secrets(item, out, depth + 1)
    elif isinstance(value, list | tuple | set | frozenset):
        for item in value:
            _collect_secrets(item, out, depth + 1)
