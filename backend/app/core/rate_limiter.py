"""Изолированный асинхронный Rate Limiter с anti-detect jitter и адаптивным backoff."""

from __future__ import annotations

import asyncio
import random
import time


class AccountRateLimiter:
    """Ограничитель частоты запросов для отдельного аккаунта FunPay."""

    def __init__(
        self,
        rate_per_second: float = 1.5,
        burst: int = 3,
        jitter_range: tuple[float, float] = (0.08, 0.35),
    ) -> None:
        if rate_per_second <= 0:
            raise ValueError("rate_per_second должен быть больше 0")
        if burst < 1:
            raise ValueError("burst должен быть не меньше 1")

        self._rate = rate_per_second
        self._capacity = float(burst)
        self._tokens = float(burst)
        self._jitter_min, self._jitter_max = jitter_range
        self._last_refill = time.monotonic()
        self._blocked_until = 0.0
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        """Ожидает доступного слота для выполнения запроса."""
        while True:
            wait_time = 0.0
            async with self._lock:
                now = time.monotonic()

                if now < self._blocked_until:
                    wait_time = self._blocked_until - now
                else:
                    elapsed = now - self._last_refill
                    self._tokens = min(
                        self._capacity,
                        self._tokens + elapsed * self._rate,
                    )
                    self._last_refill = now

                    if self._tokens >= 1.0:
                        self._tokens -= 1.0
                        break

                    wait_time = (1.0 - self._tokens) / self._rate

            await asyncio.sleep(wait_time)

        if self._jitter_max > 0:
            await asyncio.sleep(random.uniform(self._jitter_min, self._jitter_max))

    async def penalize(self, seconds: float) -> None:
        """Приостанавливает все запросы аккаунта на указанное время."""
        if seconds <= 0:
            return
        async with self._lock:
            jittered = seconds + random.uniform(0.5, 2.0)
            target = time.monotonic() + jittered
            if target > self._blocked_until:
                self._blocked_until = target
            self._tokens = 0.0

    @property
    def is_penalized(self) -> bool:
        """Возвращает True, если аккаунт находится в состоянии принудительной паузы."""
        return time.monotonic() < self._blocked_until
