"""Сервис Единого инбокса, мульти-автовыдачи, автоответчика и фильтрации Черного списка."""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from sqlalchemy import func, select

from app.core.events import Event, EventBus, EventType
from app.core.parsers.chats import parse_order_quantity
from app.db.models import (
    AutoDeliveryRule,
    AutoReplyRule,
    BlacklistEntry,
    ChatMessage,
    StockItem,
)
from app.db.session import async_session_factory
from app.security.crypto import CryptoManager

if TYPE_CHECKING:
    from app.services.account_manager import AccountManager

logger = logging.getLogger(__name__)

_AUTO_REPLY_COOLDOWN_SEC = 60.0


class InboxDeliveryService:
    """Обрабатывает события чатов, ЧС, автоответчик и атомарную мульти-автовыдачу."""

    def __init__(
        self,
        event_bus: EventBus,
        crypto: CryptoManager,
        account_manager: AccountManager,
    ) -> None:
        self.event_bus = event_bus
        self.crypto = crypto
        self.account_manager = account_manager
        self._delivery_lock = asyncio.Lock()
        self._msg_lock = asyncio.Lock()
        self._reply_cooldowns: dict[tuple[int, int, int], float] = {}
        self._unsubs = [
            event_bus.subscribe(EventType.NEW_MESSAGE, self._on_new_message),
            event_bus.subscribe(EventType.NEW_ORDER, self._on_new_order),
        ]

    def stop(self) -> None:
        for unsub in self._unsubs:
            unsub()
        self._unsubs.clear()

    @staticmethod
    async def _get_blacklist_entry(username: str) -> BlacklistEntry | None:
        if not username:
            return None
        async with async_session_factory() as db:
            return (
                await db.execute(
                    select(BlacklistEntry)
                    .where(func.lower(BlacklistEntry.username) == username.strip().lower())
                    .limit(1)
                )
            ).scalar_one_or_none()

    async def _on_new_message(self, event: Event) -> None:
        payload = event.payload
        account_id = event.account_id
        chat_id = int(payload["chat_id"])
        funpay_msg_id = int(payload.get("message_id", 0) or 0)
        username = str(payload.get("username", "unknown"))
        text = str(payload.get("text", ""))
        is_outgoing = bool(payload.get("is_outgoing", False))
        is_preload = bool(payload.get("is_preload", False))

        is_brand_new = False

        async with self._msg_lock:
            async with async_session_factory() as db:
                if funpay_msg_id > 0:
                    existing = (
                        await db.execute(
                            select(ChatMessage)
                            .where(
                                ChatMessage.account_id == account_id,
                                ChatMessage.chat_id == chat_id,
                                ChatMessage.funpay_message_id == funpay_msg_id,
                            )
                            .limit(1)
                        )
                    ).scalar_one_or_none()
                    if existing is not None:
                        if existing.is_outgoing != is_outgoing or existing.text != text:
                            existing.is_outgoing = is_outgoing
                            existing.text = text
                            await db.commit()
                        return

                if is_outgoing and funpay_msg_id > 0:
                    local_pending = (
                        await db.execute(
                            select(ChatMessage)
                            .where(
                                ChatMessage.account_id == account_id,
                                ChatMessage.chat_id == chat_id,
                                ChatMessage.funpay_message_id == 0,
                                ChatMessage.is_outgoing.is_(True),
                                ChatMessage.text == text,
                            )
                            .order_by(ChatMessage.id.desc())
                            .limit(1)
                        )
                    ).scalar_one_or_none()
                    if local_pending is not None:
                        local_pending.funpay_message_id = funpay_msg_id
                        await db.commit()
                        return

                db.add(
                    ChatMessage(
                        account_id=account_id,
                        chat_id=chat_id,
                        username=username,
                        funpay_message_id=funpay_msg_id,
                        is_outgoing=is_outgoing,
                        text=text,
                    )
                )
                await db.commit()
                is_brand_new = True

        if (
            is_brand_new
            and not is_preload
            and not is_outgoing
            and not text.startswith("[Система]")
        ):
            await self._try_auto_reply(
                account_id=account_id,
                chat_id=chat_id,
                username=username,
                incoming_text=text,
            )

    async def _try_auto_reply(
        self,
        account_id: int,
        chat_id: int,
        username: str,
        incoming_text: str,
    ) -> None:
        cleaned = incoming_text.strip().lower()
        if not cleaned:
            return

        bl = await self._get_blacklist_entry(username)
        if bl is not None and bl.block_auto_reply:
            return

        async with async_session_factory() as db:
            rules = (
                (
                    await db.execute(
                        select(AutoReplyRule)
                        .where(AutoReplyRule.enabled.is_(True))
                        .order_by(AutoReplyRule.id.asc())
                    )
                )
                .scalars()
                .all()
            )

        matched: AutoReplyRule | None = None
        for rule in rules:
            trig = rule.trigger_word.strip().lower()
            if not trig:
                continue
            if rule.match_mode == "exact" and cleaned == trig:
                matched = rule
                break
            if rule.match_mode != "exact" and trig in cleaned:
                matched = rule
                break

        if matched is None:
            return

        now = time.monotonic()
        cd_key = (account_id, chat_id, matched.id)
        last_sent = self._reply_cooldowns.get(cd_key, 0.0)
        if (now - last_sent) < _AUTO_REPLY_COOLDOWN_SEC:
            return

        self._reply_cooldowns[cd_key] = now
        reply_text = matched.reply_text.replace("{buyer}", username)

        try:
            await self.account_manager.send_chat_message(
                account_id=account_id,
                chat_id=chat_id,
                text=reply_text,
                username=username,
            )
            logger.info(
                "Автоответчик: сработал триггер '%s' в чате с %s (account_id=%s).",
                matched.trigger_word,
                username,
                account_id,
            )
        except Exception:
            logger.exception("Автоответчик: ошибка отправки ответа в чат %s", chat_id)

    async def _on_new_order(self, event: Event) -> None:
        payload = event.payload
        order_id = str(payload.get("order_id", "")).strip()
        chat_id = int(payload["chat_id"])
        buyer = str(payload.get("buyer", ""))
        raw_order_text = str(payload.get("text", ""))
        order_text = raw_order_text.lower()

        if not order_id:
            return

        # Проверка Глобального Черного списка перед выдачей товара!
        bl = await self._get_blacklist_entry(buyer)
        if bl is not None and bl.block_auto_delivery:
            logger.warning(
                "ЧЕРНЫЙ СПИСОК: Автовыдача заказа #%s заблокирована для покупателя '%s' (Причина: %s).",
                order_id,
                buyer,
                bl.reason,
            )
            return

        quantity = int(payload.get("quantity") or parse_order_quantity(raw_order_text))
        quantity = max(1, min(quantity, 100))

        async with self._delivery_lock:
            reserved_ids: list[int] = []
            reply_text: str = ""
            stock_group: str = ""

            async with async_session_factory() as db:
                already_delivered = (
                    await db.execute(
                        select(StockItem)
                        .where(StockItem.delivered_order_id == order_id)
                        .limit(1)
                    )
                ).scalar_one_or_none()
                if already_delivered is not None:
                    logger.info("Автовыдача: заказ #%s уже был обработан ранее.", order_id)
                    return

                rules = (
                    (
                        await db.execute(
                            select(AutoDeliveryRule).where(AutoDeliveryRule.enabled.is_(True))
                        )
                    )
                    .scalars()
                    .all()
                )

                matched_rule = next(
                    (r for r in rules if r.match_keyword.lower() in order_text),
                    None,
                )
                if matched_rule is None:
                    return

                stock_group = matched_rule.stock_group
                items = (
                    (
                        await db.execute(
                            select(StockItem)
                            .where(
                                StockItem.group_name == stock_group,
                                StockItem.is_used.is_(False),
                            )
                            .order_by(StockItem.id.asc())
                            .limit(quantity)
                        )
                    )
                    .scalars()
                    .all()
                )

                if len(items) < quantity:
                    logger.warning(
                        "Автовыдача: недостаточно товара в группе '%s' для заказа #%s "
                        "(нужно %d шт., на складе %d шт.).",
                        stock_group,
                        order_id,
                        quantity,
                        len(items),
                    )
                    await self.event_bus.publish(
                        Event(
                            type=EventType.LOW_STOCK_ALERT,
                            account_id=event.account_id,
                            payload={
                                "stock_group": stock_group,
                                "order_id": order_id,
                                "required": quantity,
                                "available": len(items),
                            },
                        )
                    )
                    return

                now_utc = datetime.now(timezone.utc)
                decrypted_list: list[str] = []
                for it in items:
                    decrypted_list.append(self.crypto.decrypt(it.content_enc))
                    reserved_ids.append(it.id)
                    it.is_used = True
                    it.delivered_order_id = order_id
                    it.delivered_buyer = buyer
                    it.delivered_account_id = event.account_id
                    it.delivered_at = now_utc

                joined_items = "\n".join(decrypted_list)
                reply_text = (
                    matched_rule.message_template
                    .replace("{items}", joined_items)
                    .replace("{item}", joined_items)
                    .replace("{qty}", str(quantity))
                    .replace("{order_id}", order_id)
                    .replace("{buyer}", buyer)
                )
                await db.commit()

            try:
                await self.account_manager.send_chat_message(
                    account_id=event.account_id,
                    chat_id=chat_id,
                    text=reply_text,
                    username=buyer,
                )
            except Exception:
                logger.exception(
                    "Автовыдача: ошибка отправки заказа #%s (%d шт.), возвращаем товары на склад.",
                    order_id,
                    quantity,
                )
                async with async_session_factory() as db:
                    for item_id in reserved_ids:
                        failed_item = await db.get(StockItem, item_id)
                        if failed_item is not None:
                            failed_item.is_used = False
                            failed_item.delivered_order_id = None
                            failed_item.delivered_buyer = None
                            failed_item.delivered_account_id = None
                            failed_item.delivered_at = None
                    await db.commit()
                return

            logger.info(
                "Автовыдача: заказ #%s (%s) успешно выдан (%d шт. из группы '%s').",
                order_id,
                buyer,
                quantity,
                stock_group,
            )
            await self.event_bus.publish(
                Event(
                    type=EventType.ITEM_DELIVERED,
                    account_id=event.account_id,
                    payload={
                        "order_id": order_id,
                        "buyer": buyer,
                        "stock_group": stock_group,
                        "quantity": quantity,
                    },
                )
            )
