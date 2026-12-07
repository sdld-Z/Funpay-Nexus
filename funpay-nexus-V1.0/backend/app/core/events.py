"""Асинхронная шина событий (Event Bus) для ядра, сервисов и плагинов."""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any

logger = logging.getLogger(__name__)


class EventType(StrEnum):
    """Системные и торговые события платформы."""

    ACCOUNT_INITIALIZED = "account.initialized"
    AUTH_EXPIRED = "account.auth_expired"
    CLOUDFLARE_BLOCKED = "account.cloudflare_blocked"
    RATE_LIMITED = "account.rate_limited"

    NEW_MESSAGE = "chat.new_message"
    NEW_ORDER = "order.new"
    ORDER_STATUS_CHANGED = "order.status_changed"
    NEW_REVIEW = "order.new_review"

    LOTS_RAISED = "automation.lots_raised"
    PRICE_UPDATED = "automation.price_updated"
    ITEM_DELIVERED = "automation.item_delivered"
    LOW_STOCK_ALERT = "inventory.low_stock"


@dataclass(frozen=True, slots=True)
class Event:
    """Иммутабельный объект события."""

    type: EventType
    account_id: int
    payload: dict[str, Any] = field(default_factory=dict)
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


EventHandler = Callable[[Event], Awaitable[None]]


@dataclass(slots=True)
class _Subscription:
    handler: EventHandler
    priority: int


class EventBus:
    """Асинхронная шина событий с приоритетами и изоляцией сбоев."""

    def __init__(self) -> None:
        self._subscribers: dict[EventType | str, list[_Subscription]] = defaultdict(list)

    def subscribe(
        self,
        event_type: EventType | str,
        handler: EventHandler,
        *,
        priority: int = 0,
    ) -> Callable[[], None]:
        """Подписывает обработчик на событие или '*' (все события)."""
        sub = _Subscription(handler=handler, priority=priority)
        bucket = self._subscribers[event_type]
        bucket.append(sub)
        bucket.sort(key=lambda s: s.priority, reverse=True)

        def unsubscribe() -> None:
            if sub in bucket:
                bucket.remove(sub)

        return unsubscribe

    def on(
        self,
        event_type: EventType | str,
        *,
        priority: int = 0,
    ) -> Callable[[EventHandler], EventHandler]:
        """Декоратор для регистрации обработчика события."""

        def decorator(func: EventHandler) -> EventHandler:
            self.subscribe(event_type, func, priority=priority)
            return func

        return decorator

    async def publish(self, event: Event) -> None:
        """Публикует событие всем подписчикам с учетом приоритетов."""
        subscriptions = [
            *self._subscribers.get(event.type, ()),
            *self._subscribers.get("*", ()),
        ]
        if not subscriptions:
            return

        subscriptions.sort(key=lambda s: s.priority, reverse=True)

        idx = 0
        total = len(subscriptions)
        while idx < total:
            current_priority = subscriptions[idx].priority
            batch: list[EventHandler] = []
            while idx < total and subscriptions[idx].priority == current_priority:
                batch.append(subscriptions[idx].handler)
                idx += 1

            results = await asyncio.gather(
                *(handler(event) for handler in batch),
                return_exceptions=True,
            )
            for handler, result in zip(batch, results, strict=True):
                if isinstance(result, Exception):
                    logger.exception(
                        "Ошибка в обработчике %s для события %s (account_id=%s)",
                        getattr(handler, "__qualname__", repr(handler)),
                        event.type,
                        event.account_id,
                        exc_info=result,
                    )
