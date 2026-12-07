"""Настройка логирования с маскировкой секретов и буфером для WebSocket."""

from __future__ import annotations

import logging
import re
from collections import deque
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any

_GOLDEN_KEY_RE = re.compile(
    r"""((?:golden_key|phpsessid)["']?\s*[=:]\s*["']?)([a-zA-Z0-9_-]{16,64})""",
    re.IGNORECASE,
)
_PROXY_AUTH_RE = re.compile(
    r"((?:[a-z0-9]+://)?[^:\s/@]+:)([^@\s/]+)(@)",
    re.IGNORECASE,
)
_TG_TOKEN_RE = re.compile(r"\b(\d{8,11}):([A-Za-z0-9_-]{30,45})\b")


def mask_secrets(text: str) -> str:
    """Заменяет токены FunPay, Telegram и пароли прокси на маску."""
    masked = _GOLDEN_KEY_RE.sub(r"\1***REDACTED***", text)
    masked = _PROXY_AUTH_RE.sub(r"\1***\3", masked)
    masked = _TG_TOKEN_RE.sub(r"\1:***REDACTED***", masked)
    return masked


class MaskingFormatter(logging.Formatter):
    """Форматтер, который маскирует секреты в том числе внутри трейсбеков (exc_info)."""

    def format(self, record: logging.LogRecord) -> str:
        return mask_secrets(super().format(record))


class SecretMaskingFilter(logging.Filter):
    """Фильтр logging, предотвращающий утечку токенов в консоль и Web UI."""

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str):
            record.msg = mask_secrets(record.msg)
        if record.args:
            if isinstance(record.args, dict):
                record.args = {
                    k: mask_secrets(v) if isinstance(v, str) else v
                    for k, v in record.args.items()
                }
            elif isinstance(record.args, tuple):
                record.args = tuple(
                    mask_secrets(a) if isinstance(a, str) else a for a in record.args
                )
        return True


class LiveLogHandler(logging.Handler):
    """Хранит последние N записей лога и передает новые в WebSocket-колбэк."""

    def __init__(self, max_entries: int = 200) -> None:
        super().__init__()
        self.buffer: deque[dict[str, Any]] = deque(maxlen=max_entries)
        self._listener: Callable[[dict[str, Any]], None] | None = None

    def set_listener(self, listener: Callable[[dict[str, Any]], None] | None) -> None:
        self._listener = listener

    def emit(self, record: logging.LogRecord) -> None:
        entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": mask_secrets(self.format(record)),
        }
        self.buffer.append(entry)
        if self._listener is not None:
            try:
                self._listener(entry)
            except Exception:
                pass


live_log_handler = LiveLogHandler()


def setup_logging(level: str = "INFO") -> None:
    """Инициализирует корневой логгер с маскировкой секретов и live-стримом."""
    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))

    formatter = MaskingFormatter(
        "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%H:%M:%S",
    )
    mask_filter = SecretMaskingFilter()

    console = logging.StreamHandler()
    console.setFormatter(formatter)
    console.addFilter(mask_filter)

    live_log_handler.setFormatter(MaskingFormatter("%(message)s"))
    live_log_handler.addFilter(mask_filter)

    root.handlers.clear()
    root.addHandler(console)
    root.addHandler(live_log_handler)
