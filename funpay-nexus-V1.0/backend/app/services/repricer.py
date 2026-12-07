"""Крипто-защищенный сервис Умного Репрайсера (HMAC min_price seal) и синхронизации склада."""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from decimal import Decimal
from typing import TYPE_CHECKING

from sqlalchemy import func, select

from app.core.events import Event, EventBus, EventType
from app.core.parsers.repricer import (
    calculate_smart_price,
    parse_category_competitors,
    parse_offer_edit_form,
)
from app.db.models import Account, Lot, RepricerRule, StockItem
from app.db.session import async_session_factory
from app.security.crypto import CryptoManager

if TYPE_CHECKING:
    from app.services.account_manager import AccountManager

logger = logging.getLogger(__name__)


def create_min_price_seal(
    crypto: CryptoManager,
    account_id: int,
    funpay_lot_id: int,
    min_price: Decimal,
) -> str:
    """Создает криптографическую пломбу (Fernet AES + HMAC-SHA256), привязывающую min_price к конкретному лоту."""
    canonical = f"REPRICER_SEAL|{account_id}|{funpay_lot_id}|{min_price.quantize(Decimal('0.01'))}"
    return crypto.encrypt(canonical)


def verify_min_price_seal(crypto: CryptoManager, rule: RepricerRule) -> bool:
    """Проверяет, что min_price в БД не был подменен в обход мастер-пароля."""
    try:
        decrypted = crypto.decrypt(rule.min_price_seal)
        expected = (
            f"REPRICER_SEAL|{rule.account_id}|{rule.funpay_lot_id}|"
            f"{Decimal(str(rule.min_price)).quantize(Decimal('0.01'))}"
        )
        return decrypted == expected
    except Exception:
        return False


class SmartRepricerService:
    """Фоновый воркер репрайсера с проверкой крипто-пломб и авто-синхронизацией остатков."""

    def __init__(
        self,
        event_bus: EventBus,
        crypto: CryptoManager,
        account_manager: AccountManager,
    ) -> None:
        self.event_bus = event_bus
        self.crypto = crypto
        self.account_manager = account_manager
        self._task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._run_lock = asyncio.Lock()

    async def start(self) -> None:
        self._stop_event.clear()
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._loop())
        logger.info("SmartRepricerService запущен.")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self.run_cycle()
            except Exception:
                logger.exception("Ошибка в цикле SmartRepricerService")

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=90.0)
            except TimeoutError:
                pass

    async def run_cycle(self) -> list[str]:
        """Выполняет один проход по всем активным правилам репрайсера."""
        reports: list[str] = []
        async with self._run_lock:
            async with async_session_factory() as db:
                accounts = (await db.execute(select(Account))).scalars().all()
                rules = (
                    (
                        await db.execute(
                            select(RepricerRule).where(RepricerRule.enabled.is_(True))
                        )
                    )
                    .scalars()
                    .all()
                )

                if not rules:
                    return []

                our_usernames = {a.username for a in accounts if a.username}
                our_user_ids = {a.funpay_user_id for a in accounts if a.funpay_user_id}
                acc_map = {a.id: a for a in accounts}

                for rule in rules:
                    # 1. КРИПТО-ПРОВЕРКА ЦЕЛОСТНОСТИ min_price!
                    if not verify_min_price_seal(self.crypto, rule):
                        rule.enabled = False
                        rule.last_status = "🚨 БЛОКИРОВКА: Нарушена крипто-подпись min_price!"
                        await db.commit()
                        alert_msg = (
                            f"КРИТИЧЕСКИЙ АЛЕРТ БЕЗОПАСНОСТИ: Обнаружена попытка подмены min_price в БД "
                            f"для лота #{rule.funpay_lot_id}! Правило отключено."
                        )
                        logger.error(alert_msg)
                        reports.append(alert_msg)
                        continue

                    acc = acc_map.get(rule.account_id)
                    if acc is None or acc.status != "active":
                        continue

                    try:
                        client = await self.account_manager._get_or_create_client(acc)
                        if client.user_id is None:
                            await client.start()

                        cat_resp = await client.request("GET", f"/lots/{rule.node_id}/")
                        competitors = parse_category_competitors(cat_resp.text)

                        target_price, reason = calculate_smart_price(
                            competitors,
                            our_usernames=our_usernames,
                            our_user_ids=our_user_ids,
                            min_price=Decimal(str(rule.min_price)),
                            max_price=Decimal(str(rule.max_price)),
                            step=Decimal(str(rule.step)),
                            keyword_filter=rule.keyword_filter,
                            only_online=rule.only_online,
                            ignore_single_stock=rule.ignore_single_stock,
                            max_drop_percent=rule.max_drop_percent,
                        )

                        # Проверяем остаток на складе, если включена Zero-Refund синхронизация
                        avail_stock: int | None = None
                        if rule.sync_stock_group:
                            avail_stock = int(
                                (
                                    await db.execute(
                                        select(func.count(StockItem.id)).where(
                                            StockItem.group_name == rule.sync_stock_group,
                                            StockItem.is_used.is_(False),
                                        )
                                    )
                                ).scalar()
                                or 0
                            )

                        await self._apply_lot_changes_on_funpay(
                            client=client,
                            rule=rule,
                            target_price=target_price,
                            avail_stock=avail_stock,
                        )

                        rule.last_price = target_price
                        stock_note = f" | Склад: {avail_stock} шт." if avail_stock is not None else ""
                        rule.last_status = f"{reason}{stock_note}"
                        rule.updated_at = datetime.now(timezone.utc)

                        # Обновляем локальный кэш лота
                        cached_lot = (
                            await db.execute(
                                select(Lot)
                                .where(
                                    Lot.account_id == rule.account_id,
                                    Lot.funpay_lot_id == rule.funpay_lot_id,
                                )
                                .limit(1)
                            )
                        ).scalar_one_or_none()
                        if cached_lot is not None:
                            cached_lot.price = target_price
                            if avail_stock is not None:
                                cached_lot.amount = avail_stock

                        await db.commit()
                        msg = f"Репрайсер [Лот #{rule.funpay_lot_id}]: {rule.last_status}"
                        logger.info(msg)
                        reports.append(msg)

                        await self.event_bus.publish(
                            Event(
                                type=EventType.PRICE_UPDATED,
                                account_id=rule.account_id,
                                payload={
                                    "lot_id": rule.funpay_lot_id,
                                    "new_price": str(target_price),
                                    "reason": rule.last_status,
                                },
                            )
                        )
                    except Exception as exc:
                        rule.last_status = f"Ошибка: {exc}"
                        await db.commit()
                        logger.warning("Ошибка репрайсера для лота #%s: %s", rule.funpay_lot_id, exc)

        return reports

    @staticmethod
    async def _apply_lot_changes_on_funpay(
        client,
        rule: RepricerRule,
        target_price: Decimal,
        avail_stock: int | None,
    ) -> None:
        """Загружает форму лота /lots/offerEdit и сохраняет новую цену и остаток через /lots/offerSave."""
        edit_resp = await client.request(
            "GET",
            f"/lots/offerEdit?node={rule.node_id}&offer={rule.funpay_lot_id}",
        )
        form_data = parse_offer_edit_form(edit_resp.text)
        if not form_data:
            return

        form_data["price"] = str(target_price)
        if client.csrf_token:
            form_data["csrf_token"] = client.csrf_token

        if avail_stock is not None:
            if avail_stock > 0:
                form_data["amount"] = str(avail_stock)
                form_data["active"] = "on"
            else:
                # Zero-Refund: если склад пуст (0 шт.), автоматически снимаем активность лота!
                form_data["amount"] = "0"
                form_data.pop("active", None)

        await client.request(
            "POST",
            "/lots/offerSave",
            ajax=True,
            data=form_data,
            headers={
                "Referer": f"{client.BASE_URL}/lots/offerEdit?node={rule.node_id}&offer={rule.funpay_lot_id}"
            },
        )
