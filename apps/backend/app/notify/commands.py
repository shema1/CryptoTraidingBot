"""Вхідні дії Telegram (ТЗ §10.1, §12, T5.6): кнопка «Підтвердити» і команда «Зупинити все».

- Лише чат `TELEGRAM_CHAT_ID`: решта не отримує навіть відповіді. У груповому чаті права має кожен учасник.
- «Підтвердити» зупиняє тільки повтори сповіщення — жодної дії над торгівлею чи захистом.
- «Зупинити все» — два кроки: команда лише питає; Emergency Stop запускає кнопка підтвердження з одноразовим nonce,
  чинним `CONFIRM_TTL_MS` від доставки запиту. Чинний лише останній запит.
- Оновлення, накопичені до старту, пропускаються; доки це не вдалося, не обробляється нічого.
- Кожне оновлення обробляється не більше одного разу: `offset` зсувається **до** обробки.
- Запуск Emergency Stop — окрема задача: скасування опитування (зупинка процесу) її не обриває.

Стан (nonce, offset) — лише в пам'яті: після рестарту старі кнопки підтвердження не діють.
"""

from __future__ import annotations

import asyncio
import contextlib
import secrets
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Final, Protocol

from app.core.clock import monotonic_ms
from app.core.logging import get_logger
from app.core.telegram import Button, TelegramRejected, TelegramRetryAfter, TelegramUnavailable
from app.notify.center import ACK_PREFIX

CONFIRM_TTL_MS: Final = 60_000
# Скільки Telegram тримає запит `getUpdates` без оновлень (long polling).
POLL_TIMEOUT_S: Final = 25
# Пауза після збою опитування: 1, 2, 4 … 60 с; відхилення (токен, 409 — інший процес із тим самим ботом) — 60 с.
POLL_BACKOFF_MAX_S: Final = 60
# Відповідь на команду: скільки спроб і яку паузу між ними щонайбільше чекати.
REPLY_ATTEMPTS: Final = 3
REPLY_RETRY_MAX_S: Final = 10
# Скільки при зупинці чекати, поки скасований «Зупинити все» справді завершиться.
CANCEL_WAIT_S: Final = 0.2

STOP_COMMAND: Final = "/stop_all"
_STOP_PHRASE: Final = "зупинити все"
_HELP_COMMANDS: Final = ("/start", "/help")
_CONFIRM_PREFIX: Final = "stop:"
_CANCEL_PREFIX: Final = "cancel:"

_log = get_logger("app.notify")


@dataclass(frozen=True, slots=True)
class StopAllResult:
    """Назви акаунтів: `started` — запуск записано й задача протоколу є; `unattended` — записано (входи заблоковано),
    але цей процес акаунт не веде, тож позиції ніхто не закриває; `failed` — запуск не записано."""

    started: tuple[str, ...]
    failed: tuple[str, ...] = ()
    unattended: tuple[str, ...] = ()


class CommandClient(Protocol):
    async def send_message(self, text: str, *, buttons: Sequence[Sequence[Button]] = ()) -> int: ...

    async def get_updates(self, *, offset: int | None, timeout_s: int) -> list[object]: ...

    async def answer_callback_query(self, callback_query_id: str, text: str) -> None: ...


@dataclass(frozen=True, slots=True)
class _Pending:
    nonce: str
    expires_mono: int


class TelegramCommands:
    def __init__(
        self,
        client: CommandClient,
        *,
        chat_id: str,
        host_id: str,
        acknowledge: Callable[[str], bool],
        stop_all: Callable[[], Awaitable[StopAllResult]],
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        new_nonce: Callable[[], str] = lambda: secrets.token_hex(8),
    ) -> None:
        self._client = client
        self._chat_id = int(chat_id)
        self._host_id = host_id
        self._acknowledge = acknowledge
        self._stop_all = stop_all
        self._sleep = sleep
        self._new_nonce = new_nonce
        self._offset: int | None = None
        self._failures = 0
        self._pending: _Pending | None = None
        self._stops: set[asyncio.Task[None]] = set()
        self._foreign_reported = False

    # ------------------------------------------------------------------ опитування

    async def run(self) -> None:
        """Приймати команди, доки не скасують. Збій не завершує цикл."""
        await self.skip_backlog()
        while True:
            await self.step()

    async def skip_backlog(self) -> None:
        """Відкинути все, що накопичилось до старту (повторювати, доки не вдасться).

        `offset=-1` лишає тільки останнє з накопичених, тож їх зміст і кількість невідомі: якщо було хоч щось із
        нашого чату — людині пишуться, що команди не виконано.
        """
        while True:
            try:
                updates = await self._client.get_updates(offset=-1, timeout_s=0)
            except Exception as exc:  # noqa: BLE001 — без пропуску накопиченого команди не приймаються
                await self._back_off(exc)
                continue
            self._recovered()
            break
        ours = False
        for update in updates:
            self._advance(update)
            ours = ours or self._from_chat(update)
        if ours:
            _log.warning("telegram_backlog_skipped")
            await self._reply(
                f"Бекенд (HOST_ID {self._host_id}) запущено: повідомлення й натискання, надіслані до цього, пропущено. "
                f"Якщо надсилали «Зупинити все» — повторіть {STOP_COMMAND}."
            )

    async def step(self) -> None:
        """Один `getUpdates` і обробка отриманого."""
        try:
            updates = await self._client.get_updates(offset=self._offset, timeout_s=POLL_TIMEOUT_S)
        except Exception as exc:  # noqa: BLE001 — недоступний Telegram: пауза і ще раз
            await self._back_off(exc)
            return
        self._recovered()
        for update in updates:
            self._advance(update)
            try:
                await self._handle(update)
            except Exception as exc:  # noqa: BLE001 — одне оновлення не зупиняє решту
                _log.error("telegram_command_failed", error_type=type(exc).__name__)
        # Якщо Telegram відповідає миттєво (чи двійник у тесті) — решта задач циклу не голодує.
        await asyncio.sleep(0)

    async def wait_stops(self, *, timeout_s: float) -> None:
        """Дочекатися запусків «Зупинити все», що вже йдуть; завислі — скасувати (CRITICAL)."""
        if not self._stops:
            return
        _, pending = await asyncio.wait(self._stops, timeout=timeout_s)
        if not pending:
            return
        _log.critical(
            "emergency_stop_command_interrupted",
            hint="«Зупинити все» з Telegram не завершилось до зупинки процесу: перевірте стан акаунтів",
        )
        for task in pending:
            task.cancel()
        await asyncio.wait(pending, timeout=CANCEL_WAIT_S)

    def _advance(self, update: object) -> None:
        update_id = update.get("update_id") if isinstance(update, Mapping) else None
        if type(update_id) is int and (self._offset is None or update_id >= self._offset):
            self._offset = update_id + 1

    async def _back_off(self, exc: Exception) -> None:
        # Один рядок на серію збоїв, рівень не CRITICAL — як у центрі.
        if not self._failures:
            _log.error(
                "telegram_updates_failed",
                error_type=type(exc).__name__,
                status=getattr(exc, "status", None),
                description=getattr(exc, "description", None),
                hint="409 — оновлення цього бота вже читає інший процес чи комп'ютер, або задано webhook",
            )
        self._failures += 1
        if isinstance(exc, TelegramRetryAfter):
            delay = exc.retry_after_s
        elif isinstance(exc, TelegramRejected):
            delay = POLL_BACKOFF_MAX_S
        else:
            delay = min(POLL_BACKOFF_MAX_S, 2 ** min(self._failures - 1, 6))
        await self._sleep(delay)

    def _recovered(self) -> None:
        if self._failures:
            _log.info("telegram_updates_recovered", failures=self._failures)
            self._failures = 0

    # ------------------------------------------------------------------ обробка

    def _from_chat(self, update: object) -> bool:
        if not isinstance(update, Mapping):
            return False
        message = update.get("message")
        if message is None:
            query = update.get("callback_query")
            message = query.get("message") if isinstance(query, Mapping) else None
        chat = message.get("chat") if isinstance(message, Mapping) else None
        chat_id = chat.get("id") if isinstance(chat, Mapping) else None
        if type(chat_id) is not int:
            return False
        if chat_id == self._chat_id:
            return True
        if not self._foreign_reported:  # раз на процес: сторонні не мають засмічувати лог
            self._foreign_reported = True
            _log.warning("telegram_command_foreign_chat", chat_id=chat_id)
        return False

    async def _handle(self, update: object) -> None:
        if not isinstance(update, Mapping) or not self._from_chat(update):
            return
        message = update.get("message")
        if isinstance(message, Mapping):
            await self._on_message(message)
            return
        query = update.get("callback_query")
        if isinstance(query, Mapping):
            await self._on_button(query)

    async def _on_message(self, message: Mapping[object, object]) -> None:
        text = message.get("text")
        if not isinstance(text, str):
            return
        words = text.split()
        # `/stop_all@my_bot` — так команду пише Telegram у групах.
        command = words[0].split("@", 1)[0] if len(words) == 1 else ""
        if command == STOP_COMMAND or " ".join(words).casefold() == _STOP_PHRASE:
            await self._ask_confirmation()
        elif command in _HELP_COMMANDS:
            await self._reply(
                f"Сюди приходять сповіщення бота (HOST_ID {self._host_id}). Кнопка «Підтвердити» зупиняє повтори. "
                f"{STOP_COMMAND} або «Зупинити все» — Emergency Stop усіх акаунтів цього комп'ютера "
                "(з підтвердженням)."
            )

    async def _ask_confirmation(self) -> None:
        nonce = self._new_nonce()
        self._pending = _Pending(nonce, monotonic_ms() + CONFIRM_TTL_MS)
        delivered = await self._reply(
            f"⚠️ Зупинити все (HOST_ID {self._host_id})?\n"
            "Emergency Stop закриє всі позиції й скасує всі ордери на символах ботів кожного акаунта цього "
            "комп'ютера, включно з ручними. Вихід — лише вручну.\n"
            f"Кнопка підтвердження діє {CONFIRM_TTL_MS // 1000} с.",
            buttons=(
                (Button("🛑 Так, зупинити все", f"{_CONFIRM_PREFIX}{nonce}"),),
                (Button("Скасувати", f"{_CANCEL_PREFIX}{nonce}"),),
            ),
        )
        if delivered:
            self._pending = _Pending(nonce, monotonic_ms() + CONFIRM_TTL_MS)

    async def _on_button(self, query: Mapping[object, object]) -> None:
        query_id, data = query.get("id"), query.get("data")
        if not isinstance(query_id, str) or not isinstance(data, str):
            return
        if data.startswith(ACK_PREFIX):
            found = self._acknowledge(data.removeprefix(ACK_PREFIX))
            await self._answer(
                query_id,
                "Повтори зупинено. Захист і торгівля — без змін."
                if found
                else "Сповіщення вже неактуальне (стан минув або бекенд перезапущено).",
            )
        elif data.startswith(_CANCEL_PREFIX):
            if self._pending is not None and data == f"{_CANCEL_PREFIX}{self._pending.nonce}":
                self._pending = None
            await self._answer(query_id, "Скасовано.")
        elif data.startswith(_CONFIRM_PREFIX):
            await self._on_confirm(query_id, data)

    async def _on_confirm(self, query_id: str, data: str) -> None:
        pending = self._pending
        valid = (
            pending is not None
            and secrets.compare_digest(data.encode(), f"{_CONFIRM_PREFIX}{pending.nonce}".encode())
            and monotonic_ms() < pending.expires_mono
        )
        if not valid:
            await self._answer(query_id, "Кнопка недійсна.")
            # Окремим повідомленням: спливну відповідь легко не помітити, а людина може вважати, що все зупинено.
            await self._reply(
                f"Emergency Stop НЕ запущено цією кнопкою: вона прострочена, вже використана або замінена. "
                f"Надішліть {STOP_COMMAND} ще раз."
            )
            return
        self._pending = None  # одноразовість — до будь-якого `await`
        _log.warning("telegram_stop_all_confirmed", host_id=self._host_id)
        task = asyncio.create_task(self._run_stop(), name="telegram_stop_all")
        self._stops.add(task)
        task.add_done_callback(self._stops.discard)
        await self._answer(query_id, "Запускаю Emergency Stop…")

    async def _run_stop(self) -> None:
        try:
            result = await self._stop_all()
        except Exception as exc:  # noqa: BLE001 — людина мусить дізнатися, що зупинки не сталося
            _log.critical("emergency_stop_command_failed", error_type=type(exc).__name__)
            await self._reply(
                f"🔴 Emergency Stop НЕ запущено (збій: {type(exc).__name__}). Повторіть {STOP_COMMAND} "
                "і перевірте бекенд."
            )
            return
        if not (result.started or result.unattended or result.failed):
            await self._reply(f"На цьому комп'ютері (HOST_ID {self._host_id}) немає акаунтів — зупиняти нічого.")
            return
        lines = [f"🛑 Зупинити все (HOST_ID {self._host_id})"]
        if result.started:
            lines.append(f"Emergency Stop запущено: {', '.join(result.started)}. Звіт — після завершення.")
        if result.unattended:
            lines.append(
                f"🔴 Запуск записано (входи заблоковано), але цей бекенд зараз не веде акаунт і позиції НЕ "
                f"закриваються: {', '.join(result.unattended)}. Закрийте їх вручну на біржі й перевірте бекенд "
                "(ключ, лог)."
            )
        if result.failed:
            lines.append(f"🔴 НЕ запущено: {', '.join(result.failed)}. Повторіть {STOP_COMMAND} і перевірте бекенд.")
        await self._reply("\n".join(lines))

    # ------------------------------------------------------------------ відповіді

    async def _reply(self, text: str, *, buttons: Sequence[Sequence[Button]] = ()) -> bool:
        """Відповісти в чат з кількома спробами. Не кидає (крім скасування); `False` — не доставлено."""
        for attempt in range(1, REPLY_ATTEMPTS + 1):
            try:
                await self._client.send_message(text, buttons=buttons)
                return True
            except (TelegramRetryAfter, TelegramUnavailable) as exc:
                error = type(exc).__name__
                if attempt < REPLY_ATTEMPTS:
                    delay = exc.retry_after_s if isinstance(exc, TelegramRetryAfter) else 1
                    await self._sleep(min(delay, REPLY_RETRY_MAX_S))
            except Exception as exc:  # noqa: BLE001 — відхилення чи помилка: повтор не допоможе
                error = type(exc).__name__
                break
        _log.error("telegram_reply_failed", error_type=error)
        return False

    async def _answer(self, query_id: str, text: str) -> None:
        # Лише спливна підказка: її збій не скасовує вже зробленого.
        with contextlib.suppress(TelegramUnavailable, TelegramRetryAfter, TelegramRejected):
            await self._client.answer_callback_query(query_id, text)
