"""Безопасный Telegram-мост: уведомления, Reply-ответы и полный пульт управления с телефона."""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING

from curl_cffi.requests import AsyncSession
from sqlalchemy import Integer, delete, func, select

from app.core.events import Event, EventBus, EventType
from app.db.models import Account, BlacklistEntry, StockItem, TelegramConfig
from app.db.session import async_session_factory
from app.security.crypto import CryptoManager
from app.security.logging import mask_secrets

if TYPE_CHECKING:
    from app.services.account_manager import AccountManager

logger = logging.getLogger(__name__)

_REPLY_TAG_RE = re.compile(r"#fp_(\d+)_(\d+)")


class TelegramBridgeService:
    """Асинхронный сервис интеграции с Telegram Bot API со строгой проверкой admin_chat_id."""

    def __init__(
        self,
        event_bus: EventBus,
        crypto: CryptoManager,
        account_manager: AccountManager,
        on_emergency_lock: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self.event_bus = event_bus
        self.crypto = crypto
        self.account_manager = account_manager
        self._on_emergency_lock = on_emergency_lock

        self._session: AsyncSession | None = None
        self._poll_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._last_update_id: int = 0
        self._tg_msg_map: dict[int, tuple[int, int, str]] = {}

        self._unsubs = [
            event_bus.subscribe(EventType.NEW_MESSAGE, self._on_event),
            event_bus.subscribe(EventType.NEW_ORDER, self._on_event),
            event_bus.subscribe(EventType.ITEM_DELIVERED, self._on_event),
            event_bus.subscribe(EventType.LOW_STOCK_ALERT, self._on_event),
            event_bus.subscribe(EventType.AUTH_EXPIRED, self._on_event),
            event_bus.subscribe(EventType.CLOUDFLARE_BLOCKED, self._on_event),
        ]

    async def start(self) -> None:
        self._stop_event.clear()
        if self._session is None:
            self._session = AsyncSession(timeout=25.0)
        if self._poll_task is None or self._poll_task.done():
            self._poll_task = asyncio.create_task(self._poll_updates_loop())
        logger.info("TelegramBridgeService активирован.")

    async def stop(self) -> None:
        self._stop_event.set()
        for unsub in self._unsubs:
            unsub()
        self._unsubs.clear()

        if self._poll_task is not None:
            self._poll_task.cancel()
            try:
                await self._poll_task
            except asyncio.CancelledError:
                pass
            self._poll_task = None

        if self._session is not None:
            await self._session.close()
            self._session = None

    async def _load_active_config(self) -> tuple[str, TelegramConfig] | None:
        async with async_session_factory() as db:
            cfg = (
                await db.execute(select(TelegramConfig).order_by(TelegramConfig.id.asc()).limit(1))
            ).scalar_one_or_none()
            if cfg is None or not cfg.enabled:
                return None
            try:
                token = self.crypto.decrypt(cfg.bot_token_enc)
                return token, cfg
            except Exception:
                return None

    async def send_telegram_message(
        self,
        text: str,
        *,
        map_chat: tuple[int, int, str] | None = None,
    ) -> bool:
        loaded = await self._load_active_config()
        if loaded is None or self._session is None:
            return False
        token, cfg = loaded

        url = f"https://api.telegram.org/bot{token}/sendMessage"
        try:
            resp = await self._session.post(
                url,
                json={
                    "chat_id": cfg.admin_chat_id,
                    "text": text,
                },
                timeout=12.0,
            )
            data = resp.json()
            if not data.get("ok"):
                logger.warning(
                    "Telegram API отклонил отправку: %s",
                    mask_secrets(str(data.get("description", ""))),
                )
                return False

            if map_chat is not None and isinstance(data.get("result"), dict):
                tg_msg_id = int(data["result"].get("message_id", 0))
                if tg_msg_id > 0:
                    self._tg_msg_map[tg_msg_id] = map_chat
                    if len(self._tg_msg_map) > 500:
                        oldest_key = next(iter(self._tg_msg_map))
                        self._tg_msg_map.pop(oldest_key, None)
            return True
        except Exception as exc:
            logger.warning("Ошибка отправки в Telegram: %s", mask_secrets(str(exc)))
            return False

    async def _on_event(self, event: Event) -> None:
        loaded = await self._load_active_config()
        if loaded is None:
            return
        _, cfg = loaded
        p = event.payload

        if event.type == EventType.NEW_MESSAGE:
            if not cfg.notify_messages:
                return
            if p.get("is_preload") or p.get("is_outgoing"):
                return
            msg_text = str(p.get("text", ""))
            if msg_text.startswith("[Система]"):
                return
            chat_id = int(p.get("chat_id", 0))
            buyer = str(p.get("username", "Покупатель"))
            text = (
                f"💬 Новое сообщение [Аккаунт #{event.account_id}]\n"
                f"От: {buyer}\n"
                f"Текст: {msg_text}\n\n"
                f"↩️ Ответьте (Reply) на это сообщение, чтобы отправить ответ на FunPay\n"
                f"#fp_{event.account_id}_{chat_id}"
            )
            await self.send_telegram_message(
                text,
                map_chat=(event.account_id, chat_id, buyer),
            )

        elif event.type == EventType.NEW_ORDER:
            if not cfg.notify_orders:
                return
            order_id = p.get("order_id", "")
            buyer = p.get("buyer", "")
            qty = p.get("quantity", 1)
            chat_id = int(p.get("chat_id", 0))
            text = (
                f"💰 Новый оплаченный заказ #{order_id} ({qty} шт.)\n"
                f"Покупатель: {buyer} [Аккаунт #{event.account_id}]\n"
                f"Описание: {p.get('text', '')}\n"
                f"#fp_{event.account_id}_{chat_id}"
            )
            await self.send_telegram_message(
                text,
                map_chat=(event.account_id, chat_id, str(buyer)),
            )

        elif event.type == EventType.ITEM_DELIVERED:
            if not cfg.notify_orders:
                return
            text = (
                f"✅ Автовыдача выполнена: заказ #{p.get('order_id')}\n"
                f"Покупатель: {p.get('buyer')}\n"
                f"Группа склада: {p.get('stock_group')} ({p.get('quantity', 1)} шт.)"
            )
            await self.send_telegram_message(text)

        elif event.type == EventType.LOW_STOCK_ALERT:
            if not cfg.notify_alerts:
                return
            text = (
                f"⚠️ ВНИМАНИЕ: Не хватило товара на складе!\n"
                f"Заказ: #{p.get('order_id')}\n"
                f"Группа склада: {p.get('stock_group')}\n"
                f"Требовалось: {p.get('required', 1)} шт., доступно: {p.get('available', 0)} шт."
            )
            await self.send_telegram_message(text)

        elif event.type in (EventType.AUTH_EXPIRED, EventType.CLOUDFLARE_BLOCKED):
            if not cfg.notify_alerts:
                return
            text = (
                f"🚨 Алерт безопасности [Аккаунт #{event.account_id}]\n"
                f"Событие: {event.type}"
            )
            await self.send_telegram_message(text)

    async def _poll_updates_loop(self) -> None:
        while not self._stop_event.is_set():
            loaded = await self._load_active_config()
            if loaded is None or self._session is None:
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=5.0)
                except TimeoutError:
                    pass
                continue

            token, cfg = loaded
            url = f"https://api.telegram.org/bot{token}/getUpdates"
            try:
                resp = await self._session.post(
                    url,
                    json={
                        "offset": self._last_update_id + 1,
                        "timeout": 15,
                        "allowed_updates": ["message"],
                    },
                    timeout=22.0,
                )
                data = resp.json()
                if not data.get("ok"):
                    await asyncio.sleep(5.0)
                    continue

                for upd in data.get("result", []):
                    upd_id = int(upd.get("update_id", 0))
                    if upd_id > self._last_update_id:
                        self._last_update_id = upd_id
                    await self._handle_tg_message(upd.get("message") or {}, cfg.admin_chat_id)

            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.debug("Пауза Telegram polling: %s", mask_secrets(str(exc)))
                await asyncio.sleep(4.0)

    async def _handle_tg_message(self, msg: dict, admin_chat_id: int) -> None:
        chat_id = int((msg.get("chat") or {}).get("id", 0))
        from_id = int((msg.get("from") or {}).get("id", 0))

        # СТРОГАЯ ПРОВЕРКА: игнорируем любые сообщения не от владельца
        if chat_id != admin_chat_id or from_id != admin_chat_id:
            return

        text = str(msg.get("text") or "").strip()
        if not text:
            return

        if text.startswith("/help") or text.startswith("/start"):
            help_msg = (
                "🤖 Пульт управления FunPay Nexus:\n\n"
                "• /status — баланс и статус всех аккаунтов\n"
                "• /raise — принудительно поднять лоты на всех аккаунтах\n"
                "• /stock — остатки товаров на складе\n"
                "• /addstock <группа> (и товары с новой строки) — пополнить склад\n"
                "• /ban <ник> [причина] — добавить покупателя в Глобальный ЧС\n"
                "• /unban <ник> — убрать покупателя из ЧС\n"
                "• /dossier <номер_заказа> — выгрузить досье для арбитража\n"
                "• /reply <acc_id> <chat_id> <текст> — написать в чат по ID\n"
                "• /lock — 🔴 КРАСНАЯ КНОПКА (стереть ключи из RAM и заблокировать панель)\n\n"
                "💡 Чтобы ответить покупателю, просто смахните его сообщение влево (Reply)!"
            )
            await self.send_telegram_message(help_msg)
            return

        if text.startswith("/status"):
            async with async_session_factory() as db:
                accounts = (await db.execute(select(Account).order_by(Account.id.asc()))).scalars().all()
            if not accounts:
                await self.send_telegram_message("FunPay Nexus активен. Аккаунты еще не добавлены.")
                return
            lines = ["📊 Статус аккаунтов FunPay Nexus:"]
            for a in accounts:
                ar = "ВКЛ" if a.auto_raise_enabled else "ВЫКЛ"
                lines.append(
                    f"• #{a.id} {a.label} (@{a.username or '—'}): {a.balance} {a.currency} [{a.status}] (Автоподнятие: {ar})"
                )
            await self.send_telegram_message("\n".join(lines))
            return

        if text.startswith("/raise"):
            async with async_session_factory() as db:
                accounts = (
                    (await db.execute(select(Account).where(Account.status == "active")))
                    .scalars()
                    .all()
                )
            if not accounts:
                await self.send_telegram_message("Нет активных аккаунтов для поднятия лотов.")
                return
            all_msgs: list[str] = []
            for acc in accounts:
                msgs = await self.account_manager.raise_account_lots(acc.id, force=True)
                all_msgs.extend(msgs)
            report = "\n".join(all_msgs) if all_msgs else "Нет синхронизированных категорий."
            await self.send_telegram_message(f"🚀 Результат поднятия лотов:\n{report}")
            return

        if text.startswith("/stock"):
            async with async_session_factory() as db:
                stmt = (
                    select(
                        StockItem.group_name,
                        func.count(StockItem.id).label("total"),
                        func.sum(StockItem.is_used.cast(Integer)).label("used"),
                    )
                    .group_by(StockItem.group_name)
                    .order_by(StockItem.group_name.asc())
                )
                rows = (await db.execute(stmt)).all()
            if not rows:
                await self.send_telegram_message("📦 Склад пуст.")
                return
            lines = ["📦 Остатки на складе FunPay Nexus:"]
            for r in rows:
                used = int(r.used or 0)
                avail = r.total - used
                lines.append(f"• {r.group_name}: доступно {avail} шт. (выдано {used} / всего {r.total})")
            await self.send_telegram_message("\n".join(lines))
            return

        if text.startswith("/addstock"):
            raw_lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
            first_parts = raw_lines[0].split(maxsplit=2)
            if len(first_parts) < 2:
                await self.send_telegram_message(
                    "Формат пополнения склада:\n/addstock <группа>\nтовар_1\nтовар_2\n\nИли в одну строку:\n/addstock <группа> <товар>"
                )
                return
            group_name = first_parts[1].strip()
            items_to_add: list[str] = []
            if len(first_parts) == 3 and first_parts[2].strip():
                items_to_add.append(first_parts[2].strip())
            if len(raw_lines) > 1:
                items_to_add.extend(raw_lines[1:])
            if not items_to_add:
                await self.send_telegram_message("Укажите хотя бы один товар после названия группы.")
                return
            async with async_session_factory() as db:
                for item_str in items_to_add:
                    db.add(StockItem(group_name=group_name, content_enc=self.crypto.encrypt(item_str)))
                await db.commit()
            await self.send_telegram_message(
                f"✅ На склад в группу '{group_name}' добавлено и зашифровано (AES): {len(items_to_add)} шт."
            )
            return

        if text.startswith("/ban"):
            parts = text.split(maxsplit=2)
            if len(parts) < 2:
                await self.send_telegram_message("Формат: /ban <ник_покупателя> [причина]")
                return
            uname = parts[1].strip()
            reason = parts[2].strip() if len(parts) > 2 else "Заблокирован из Telegram"
            async with async_session_factory() as db:
                existing = (
                    await db.execute(
                        select(BlacklistEntry).where(func.lower(BlacklistEntry.username) == uname.lower()).limit(1)
                    )
                ).scalar_one_or_none()
                if existing is not None:
                    existing.reason = reason
                else:
                    db.add(BlacklistEntry(username=uname, reason=reason))
                await db.commit()
            await self.send_telegram_message(f"🚫 Покупатель '{uname}' добавлен в Глобальный ЧС ({reason}).")
            return

        if text.startswith("/unban"):
            parts = text.split(maxsplit=1)
            if len(parts) < 2:
                await self.send_telegram_message("Формат: /unban <ник_покупателя>")
                return
            uname = parts[1].strip()
            async with async_session_factory() as db:
                res = await db.execute(
                    delete(BlacklistEntry).where(func.lower(BlacklistEntry.username) == uname.lower())
                )
                await db.commit()
            if res.rowcount and res.rowcount > 0:
                await self.send_telegram_message(f"✅ Покупатель '{uname}' удален из Черного списка.")
            else:
                await self.send_telegram_message(f"Покупатель '{uname}' не найден в ЧС.")
            return

        if text.startswith("/dossier"):
            parts = text.split(maxsplit=1)
            if len(parts) < 2:
                await self.send_telegram_message("Формат: /dossier <номер_заказа>")
                return
            order_id = parts[1].strip().lstrip("#").upper()
            async with async_session_factory() as db:
                items = (
                    (
                        await db.execute(
                            select(StockItem)
                            .where(func.upper(StockItem.delivered_order_id) == order_id)
                            .order_by(StockItem.id.asc())
                        )
                    )
                    .scalars()
                    .all()
                )
            if not items:
                await self.send_telegram_message(f"Заказ #{order_id} не найден в истории автовыдачи.")
                return
            first = items[0]
            decrypted_list: list[str] = []
            for idx, it in enumerate(items, 1):
                try:
                    val = self.crypto.decrypt(it.content_enc)
                except Exception:
                    val = "[Ошибка расшифровки]"
                decrypted_list.append(f"  [{idx}] {val}")
            delivered_str = first.delivered_at.isoformat() if first.delivered_at else "—"
            report = (
                f"⚖️ ДОСЬЕ АВТОВЫДАЧИ ДЛЯ АРБИТРАЖА FUNPAY\n"
                f"Номер заказа: #{order_id}\n"
                f"Покупатель: {first.delivered_buyer or '—'}\n"
                f"Аккаунт продавца ID: #{first.delivered_account_id or '—'}\n"
                f"Время выдачи (UTC): {delivered_str}\n"
                f"Группа склада: {first.group_name}\n"
                f"Выдано единиц: {len(items)} шт.\n"
                f"Выданный товар:\n" + "\n".join(decrypted_list)
            )
            await self.send_telegram_message(report)
            return

        if text.startswith("/lock"):
            await self.send_telegram_message(
                "🔴 ЭКСТРЕННАЯ БЛОКИРОВКА ВЫПОЛНЕНА!\n"
                "Ключи шифрования стерты из оперативной памяти (RAM), фоновые воркеры и веб-сессии остановлены.\n"
                "Разблокировать панель можно только локально мастер-паролем."
            )
            if self._on_emergency_lock is not None:
                asyncio.create_task(self._on_emergency_lock())
            return

        if text.startswith("/reply "):
            parts = text.split(maxsplit=3)
            if len(parts) < 4 or not parts[1].isdigit() or not parts[2].isdigit():
                await self.send_telegram_message("Формат: /reply <account_id> <chat_id> <текст>")
                return
            acc_id, fp_chat_id, reply_body = int(parts[1]), int(parts[2]), parts[3]
            await self._forward_reply_to_funpay(acc_id, fp_chat_id, reply_body)
            return

        reply_to = msg.get("reply_to_message")
        if isinstance(reply_to, dict):
            reply_msg_id = int(reply_to.get("message_id", 0))
            mapped = self._tg_msg_map.get(reply_msg_id)
            if mapped is not None:
                acc_id, fp_chat_id, buyer = mapped
                await self._forward_reply_to_funpay(acc_id, fp_chat_id, text, buyer=buyer)
                return

            orig_text = str(reply_to.get("text") or "")
            tag_match = _REPLY_TAG_RE.search(orig_text)
            if tag_match:
                acc_id = int(tag_match.group(1))
                fp_chat_id = int(tag_match.group(2))
                await self._forward_reply_to_funpay(acc_id, fp_chat_id, text)

    async def _forward_reply_to_funpay(
        self,
        account_id: int,
        chat_id: int,
        text: str,
        buyer: str = "",
    ) -> None:
        try:
            await self.account_manager.send_chat_message(
                account_id=account_id,
                chat_id=chat_id,
                text=text,
                username=buyer,
            )
            await self.send_telegram_message(f"✅ Ответ отправлен в чат #{chat_id} (Аккаунт #{account_id}).")
        except Exception as exc:
            await self.send_telegram_message(f"❌ Ошибка отправки ответа: {mask_secrets(str(exc))}")
