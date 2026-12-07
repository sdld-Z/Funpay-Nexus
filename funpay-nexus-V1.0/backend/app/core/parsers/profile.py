"""Изолированный парсер профиля, баланса и app-data из HTML FunPay (selectolax)."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from decimal import Decimal

from selectolax.lexbor import LexborHTMLParser as HTMLParser

_BALANCE_NUM_RE = re.compile(r"([\d\s.,]+)")


@dataclass(frozen=True, slots=True)
class ParsedProfile:
    """Данные авторизованного аккаунта, извлеченные со страницы FunPay."""

    user_id: int
    csrf_token: str
    username: str
    balance_value: Decimal
    currency: str


def parse_app_data(html: str) -> dict[str, object]:
    """Извлекает словарь из атрибута data-app-data тега <body>."""
    tree = HTMLParser(html)
    body = tree.css_first("body")
    if body is None:
        return {}
    raw = body.attributes.get("data-app-data")
    if not raw:
        return {}
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else {}
    except json.JSONDecodeError:
        return {}


def parse_profile(html: str) -> ParsedProfile | None:
    """Парсит профиль, баланс и CSRF-токен с любой авторизованной страницы FunPay.

    Возвращает None, если пользователь не авторизован (userId == 0).
    """
    tree = HTMLParser(html)
    app_data = parse_app_data(html)

    user_id = int(app_data.get("userId", 0) or 0)
    csrf_token = str(app_data.get("csrf-token") or "")
    if user_id <= 0 or not csrf_token:
        return None

    username_node = tree.css_first(".user-link-name")
    username = username_node.text(strip=True) if username_node else f"user_{user_id}"

    balance_node = tree.css_first(".badge-balance")
    balance_value = Decimal("0.00")
    currency = "RUB"
    if balance_node:
        raw_balance = balance_node.text(strip=True)
        if "$" in raw_balance or "USD" in raw_balance.upper():
            currency = "USD"
        elif "€" in raw_balance or "EUR" in raw_balance.upper():
            currency = "EUR"
        match = _BALANCE_NUM_RE.search(raw_balance)
        if match:
            cleaned = match.group(1).replace(" ", "").replace("\xa0", "").replace(",", ".")
            try:
                balance_value = Decimal(cleaned)
            except Exception:
                balance_value = Decimal("0.00")

    return ParsedProfile(
        user_id=user_id,
        csrf_token=csrf_token,
        username=username,
        balance_value=balance_value,
        currency=currency,
    )
