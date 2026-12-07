"""Оркестратор мультиаккаунтинга и фонового автоподнятия лотов."""

from __future__ import annotations

import asyncio
import logging
import random
from datetime import datetime, timedelta, timezone

from sqlalchemy import delete, select

from app.core.client import AccountConfig, FunPayClient
from app.core.events import Event, EventBus, EventType
from app.core.exceptions import (
    AuthExpiredError,
    CloudflareBlockedError,
    FunPayError,
    RaiseCooldownError,
)
from app.core.rate_limiter import AccountRateLimiter
from app.db.models import Account, ChatMessage, Lot, RaiseState
from app.db.session import async_session_factory
from app.security.crypto import CryptoManager
from app.security.logging import mask_secrets

logger = logging.getLogger(__name__)


class AccountManager:
    """Управляет жизненным циклом всех аккаунтов FunPay и фоновым автоподнятием."""

    def __init__(self, event_bus: EventBus, crypto: CryptoManager) -> None:
        self.event_bus = event_bus
        self.crypto = crypto
        self._clients: dict[int, FunPayClient] = {}
        self._worker_task: asyncio.Task[None] | None = None
        self._runner_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()

    async def start(self) -> None:
        """Загружает все аккаунты из БД, инициализирует клиенты и запускает воркеры."""
        self._stop_event.clear()
        async with async_session_factory() as db:
            accounts = (await db.execute(select(Account))).scalars().all()

        for acc in accounts:
            asyncio.create_task(self.sync_account(acc.id))

        self._worker_task = asyncio.create_task(self._auto_raise_loop())
        self._runner_task = asyncio.create_task(self._runner_loop())
        logger.info("AccountManager запущен (аккаунтов в БД: %d).", len(accounts))

    async def stop(self) -> None:
        """Останавливает все фоновые воркеры и затирает ключи в памяти."""
        self._stop_event.set()
        for task in (self._worker_task, self._runner_task):
            if task is not None:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._worker_task = None
        self._runner_task = None

        for client in list(self._clients.values()):
            await client.close()
            client._config.golden_key = ""
            client._config.proxy_url = None
        self._clients.clear()
        logger.info("AccountManager остановлен, ключи очищены из памяти.")

    async def remove_client(self, account_id: int) -> None:
        """Закрывает и удаляет клиент удаленного аккаунта."""
        client = self._clients.pop(account_id, None)
        if client is not None:
            await client.close()
            client._config.golden_key = ""
            client._config.proxy_url = None

    async def _get_or_create_client(self, account: Account) -> FunPayClient:
        existing = self._clients.get(account.id)
        if existing is not None:
            return existing

        golden_key = self.crypto.decrypt(account.golden_key_enc)
        proxy_url = (
            self.crypto.decrypt(account.proxy_url_enc) if account.proxy_url_enc else None
        )
        config = AccountConfig(
            account_id=account.id,
            golden_key=golden_key,
            proxy_url=proxy_url,
            impersonate=account.impersonate_profile or "chrome124",
        )
        limiter = AccountRateLimiter(rate_per_second=float(account.rate_limit_rps or 1.5))
        client = FunPayClient(config=config, event_bus=self.event_bus, rate_limiter=limiter)
        self._clients[account.id] = client
        return client

    async def sync_account(self, account_id: int) -> dict[str, object]:
        """Синхронизирует профиль, баланс и лоты аккаунта с FunPay."""
        async with async_session_factory() as db:
            account = await db.get(Account, account_id)
            if account is None:
                raise ValueError(f"Аккаунт {account_id} не найден.")

            client = await self._get_or_create_client(account)
            try:
                profile = await client.start()
                parsed_lots = await client.fetch_user_lots()

                account.funpay_user_id = profile.user_id
                account.username = profile.username
                account.balance = profile.balance_value
                account.currency = profile.currency
                account.status = "active"
                account.last_error = None
                account.last_sync_at = datetime.now(timezone.utc)

                await db.execute(delete(Lot).where(Lot.account_id == account.id))

                seen_nodes: dict[int, tuple[int, str]] = {}
                for pl in parsed_lots:
                    db.add(
                        Lot(
                            account_id=account.id,
                            funpay_lot_id=pl.funpay_lot_id,
                            game_id=pl.game_id,
                            node_id=pl.node_id,
                            category_name=pl.category_name,
                            title=pl.title,
                            price=pl.price,
                            currency=pl.currency,
                            amount=pl.amount,
                        )
                    )
                    if pl.node_id > 0 and pl.game_id > 0:
                        seen_nodes[pl.node_id] = (pl.game_id, pl.category_name)

                existing_states = {
                    rs.node_id: rs
                    for rs in (
                        await db.execute(
                            select(RaiseState).where(RaiseState.account_id == account.id)
                        )
                    )
                    .scalars()
                    .all()
                }
                for node_id, (game_id, cat_name) in seen_nodes.items():
                    if node_id not in existing_states:
                        db.add(
                            RaiseState(
                                account_id=account.id,
                                game_id=game_id,
                                node_id=node_id,
                                category_name=cat_name,
                            )
                        )

                await db.commit()
                logger.info(
                    "Синхронизирован аккаунт '%s' (%s): баланс %s %s, лотов: %d.",
                    account.label,
                    profile.username,
                    profile.balance_value,
                    profile.currency,
                    len(parsed_lots),
                )
                return {"status": "active", "lots_count": len(parsed_lots)}

            except AuthExpiredError as exc:
                account.status = "auth_expired"
                safe_err = mask_secrets(str(exc))
                account.last_error = safe_err
                await db.commit()
                logger.error("Аккаунт '%s': golden_key истек или неверен.", account.label)
                return {"status": "auth_expired", "error": safe_err}
            except CloudflareBlockedError as exc:
                account.status = "cf_blocked"
                safe_err = mask_secrets(str(exc))
                account.last_error = safe_err
                await db.commit()
                logger.error("Аккаунт '%s': блокировка Cloudflare (403).", account.label)
                return {"status": "cf_blocked", "error": safe_err}
            except FunPayError as exc:
                account.status = "error"
                safe_err = mask_secrets(str(exc))
                account.last_error = safe_err
                await db.commit()
                logger.error("Ошибка синхронизации '%s': %s", account.label, exc)
                return {"status": "error", "error": safe_err}

    async def raise_account_lots(self, account_id: int, *, force: bool = False) -> list[str]:
        """Поднимает лоты во всех категориях аккаунта, у которых вышел кулдаун."""
        messages: list[str] = []
        now = datetime.now(timezone.utc)

        async with async_session_factory() as db:
            account = await db.get(Account, account_id)
            if account is None:
                return ["Аккаунт не найден."]

            states = (
                (
                    await db.execute(
                        select(RaiseState).where(RaiseState.account_id == account_id)
                    )
                )
                .scalars()
                .all()
            )
            if not states:
                return ["Нет синхронизированных категорий для поднятия."]

            client = await self._get_or_create_client(account)
            if client.user_id is None:
                await client.start()

            for state in states:
                next_raise = state.next_raise_at
                if next_raise is not None and next_raise.tzinfo is None:
                    next_raise = next_raise.replace(tzinfo=timezone.utc)

                if not force and next_raise is not None and next_raise > now:
                    continue

                try:
                    result = await client.raise_lots(state.game_id, state.node_id)
                    jitter_sec = random.randint(45, 240)
                    state.last_raised_at = now
                    state.next_raise_at = now + timedelta(hours=2, seconds=jitter_sec)
                    msg = f"[{account.label}] {state.category_name}: {result.message}"
                    messages.append(msg)
                    logger.info(msg)
                except RaiseCooldownError as exc:
                    jitter_sec = random.randint(20, 90)
                    state.next_raise_at = now + timedelta(seconds=exc.wait_seconds + jitter_sec)
                    msg = (
                        f"[{account.label}] {state.category_name}: кулдаун "
                        f"(повтор через ~{exc.wait_seconds // 60} мин.)"
                    )
                    messages.append(msg)
                    logger.info(msg)
                except FunPayError as exc:
                    msg = f"[{account.label}] {state.category_name}: ошибка — {exc}"
                    messages.append(msg)
                    logger.warning(msg)

            await db.commit()

        return messages

    async def _auto_raise_loop(self) -> None:
        """Фоновый цикл умного автоподнятия для всех активных аккаунтов."""
        while not self._stop_event.is_set():
            try:
                async with async_session_factory() as db:
                    accounts = (
                        (
                            await db.execute(
                                select(Account).where(
                                    Account.auto_raise_enabled.is_(True),
                                    Account.status == "active",
                                )
                            )
                        )
                        .scalars()
                        .all()
                    )

                for acc in accounts:
                    if self._stop_event.is_set():
                        break
                    await self.raise_account_lots(acc.id, force=False)
                    await asyncio.sleep(random.uniform(1.5, 4.0))

            except Exception:
                logger.exception("Ошибка в цикле автоподнятия")

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=60.0)
            except TimeoutError:
                pass

    async def sync_chat_dialog(
        self,
        account_id: int,
        chat_id: int,
        username: str = "",
    ) -> int:
        """Принудительно синхронизирует историю выбранного диалога с FunPay и чинит авторов."""
        async with async_session_factory() as db:
            account = await db.get(Account, account_id)
            if account is None:
                raise ValueError(f"Аккаунт {account_id} не найден.")
            client = await self._get_or_create_client(account)
            if client.user_id is None:
                await client.start()

            history = await client.fetch_chat_history(chat_id, after_message_id=0)
            dialog_name = username
            if not dialog_name:
                for m in history:
                    if not m.is_system and m.author_id != client.user_id and m.author_username:
                        dialog_name = m.author_username
                        break
            dialog_name = dialog_name or f"chat_{chat_id}"

            await db.execute(
                delete(ChatMessage).where(
                    ChatMessage.account_id == account_id,
                    ChatMessage.chat_id == chat_id,
                    ChatMessage.funpay_message_id == 0,
                )
            )
            await db.commit()

            for msg in history[-30:]:
                is_outgoing = (
                    not msg.is_system
                    and msg.author_id is not None
                    and msg.author_id == client.user_id
                )
                await self.event_bus.publish(
                    Event(
                        type=EventType.NEW_MESSAGE,
                        account_id=account_id,
                        payload={
                            "chat_id": chat_id,
                            "username": dialog_name,
                            "text": f"[Система] {msg.text}" if msg.is_system else msg.text,
                            "message_id": msg.message_id,
                            "is_outgoing": is_outgoing,
                            "is_preload": True,
                        },
                    )
                )
            return len(history)

    async def send_chat_message(
        self,
        account_id: int,
        chat_id: int,
        text: str,
        username: str = "",
    ) -> None:
        """Отправляет сообщение в чат FunPay и сохраняет его в локальный инбокс."""
        async with async_session_factory() as db:
            account = await db.get(Account, account_id)
            if account is None:
                raise ValueError(f"Аккаунт {account_id} не найден.")
            client = await self._get_or_create_client(account)
            if client.user_id is None:
                await client.start()

            await client.send_message(chat_id, text)

            db.add(
                ChatMessage(
                    account_id=account_id,
                    chat_id=chat_id,
                    username=username or f"chat_{chat_id}",
                    funpay_message_id=0,
                    is_outgoing=True,
                    text=text,
                )
            )
            await db.commit()

    async def _runner_loop(self) -> None:
        """Фоновый опрос /runner/ для получения новых сообщений и заказов."""
        while not self._stop_event.is_set():
            try:
                async with async_session_factory() as db:
                    accounts = (
                        (
                            await db.execute(
                                select(Account).where(Account.status == "active")
                            )
                        )
                        .scalars()
                        .all()
                    )

                for acc in accounts:
                    if self._stop_event.is_set():
                        break
                    try:
                        client = await self._get_or_create_client(acc)
                        if client.user_id is not None:
                            await client.poll_runner()
                    except FunPayError as exc:
                        logger.warning("Ошибка runner для '%s': %s", acc.label, exc)

            except Exception:
                logger.exception("Ошибка в цикле runner")

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=4.0)
            except TimeoutError:
                pass
