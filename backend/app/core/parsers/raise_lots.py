"""Изолированный парсер ответов эндпоинта автоподнятия /lots/raise."""

from __future__ import annotations

import re

from selectolax.lexbor import LexborHTMLParser as HTMLParser

_WAIT_TIME_RE = re.compile(
    r"(?:через|подождите|in|wait)\s+(\d+)\s*(сек|мин|час|sec|min|hour)",
    re.IGNORECASE,
)


def parse_modal_node_ids(modal_html: str) -> list[int]:
    """Извлекает список node_ids[] из модального окна выбора категорий."""
    tree = HTMLParser(modal_html)
    ids: list[int] = []
    for inp in tree.css('input[name="node_ids[]"]'):
        val = inp.attributes.get("value")
        if val and val.isdigit():
            ids.append(int(val))
    return ids


def parse_cooldown_seconds(message: str) -> int | None:
    """Извлекает время ожидания кулдауна в секундах из текста ответа FunPay."""
    match = _WAIT_TIME_RE.search(message)
    if not match:
        return None
    value = int(match.group(1))
    unit = match.group(2).lower()
    if unit.startswith(("час", "hour")):
        return value * 3600
    if unit.startswith(("мин", "min")):
        return value * 60
    return value
