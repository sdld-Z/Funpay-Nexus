"""Unit-тесты Event Bus, Rate Limiter и маскировки секретов."""

from __future__ import annotations

import asyncio

from app.core.events import Event, EventBus, EventType
from app.core.rate_limiter import AccountRateLimiter
from app.security.logging import mask_secrets


def test_event_bus_priority_and_error_isolation() -> None:
    async def _run() -> None:
        bus = EventBus()
        order: list[str] = []

        async def high(_: Event) -> None:
            order.append("high")

        async def broken(_: Event) -> None:
            raise RuntimeError("boom")

        async def low(_: Event) -> None:
            order.append("low")

        bus.subscribe(EventType.LOTS_RAISED, low, priority=1)
        bus.subscribe(EventType.LOTS_RAISED, broken, priority=5)
        bus.subscribe(EventType.LOTS_RAISED, high, priority=10)

        await bus.publish(Event(type=EventType.LOTS_RAISED, account_id=1))
        assert order == ["high", "low"]

    asyncio.run(_run())


def test_rate_limiter_penalize() -> None:
    async def _run() -> None:
        limiter = AccountRateLimiter(rate_per_second=10.0, burst=2, jitter_range=(0.0, 0.0))
        await limiter.acquire()
        assert not limiter.is_penalized
        await limiter.penalize(0.2)
        assert limiter.is_penalized

    asyncio.run(_run())


def test_mask_secrets() -> None:
    raw = "golden_key=0123456789abcdef0123456789abcdef proxy=socks5://user:superpass@1.2.3.4:1080"
    masked = mask_secrets(raw)
    assert "0123456789abcdef0123456789abcdef" not in masked
    assert "superpass" not in masked
    assert "***REDACTED***" in masked
