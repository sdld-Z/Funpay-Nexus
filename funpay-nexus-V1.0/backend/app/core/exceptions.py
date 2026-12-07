"""Иерархия исключений для FunPay Client Engine."""

from __future__ import annotations


class FunPayError(Exception):
    """Базовое исключение для всех ошибок взаимодействия с FunPay."""


class AuthExpiredError(FunPayError):
    """Истек или невалиден golden_key (требуется повторная авторизация)."""


class CloudflareBlockedError(FunPayError):
    """Запрос заблокирован защитой Cloudflare (HTTP 403 / challenge)."""


class RateLimitError(FunPayError):
    """Превышен лимит запросов (HTTP 429 Too Many Requests)."""

    def __init__(self, message: str, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class NetworkError(FunPayError):
    """Сетевая ошибка (таймаут, недоступный прокси, разрыв соединения)."""


class RaiseCooldownError(FunPayError):
    """Лоты категории еще находятся на кулдауне автоподнятия."""

    def __init__(self, message: str, wait_seconds: int) -> None:
        super().__init__(message)
        self.wait_seconds = wait_seconds
