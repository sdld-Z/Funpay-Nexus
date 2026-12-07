"""Изолированный парсер категорий и лотов продавца из HTML профиля FunPay."""

from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import Decimal

from selectolax.lexbor import LexborHTMLParser as HTMLParser

_NODE_ID_RE = re.compile(r"/lots/(\d+)/?")
_LOT_ID_RE = re.compile(r"[?&]id=(\d+)")
_PRICE_RE = re.compile(r"([\d\s.,]+)")


@dataclass(frozen=True, slots=True)
class ParsedLot:
    """Структура лота со страницы профиля продавца."""

    funpay_lot_id: int
    node_id: int
    game_id: int
    category_name: str
    title: str
    price: Decimal
    currency: str
    amount: int | None


def parse_user_lots(html: str) -> list[ParsedLot]:
    """Извлекает список лотов и категорий со страницы /users/{user_id}/."""
    tree = HTMLParser(html)
    lots: list[ParsedLot] = []

    for block in tree.css(".offer"):
        title_link = block.css_first(".offer-list-title a")
        if title_link is None:
            continue

        category_name = title_link.text(strip=True)
        href = title_link.attributes.get("href") or ""
        node_match = _NODE_ID_RE.search(href)
        node_id = int(node_match.group(1)) if node_match else 0

        # Пытаемся извлечь game_id из кнопки поднятия, если она есть в блоке
        raise_btn = block.css_first("button[data-game]")
        game_id = int(raise_btn.attributes["data-game"]) if raise_btn and "data-game" in raise_btn.attributes else 0

        for item in block.css("a.tc-item"):
            item_href = item.attributes.get("href") or ""
            lot_match = _LOT_ID_RE.search(item_href)
            if not lot_match:
                continue
            lot_id = int(lot_match.group(1))

            desc_node = item.css_first(".tc-desc-text")
            title = desc_node.text(strip=True) if desc_node else f"Lot #{lot_id}"

            price_node = item.css_first(".tc-price")
            price = Decimal("0.00")
            currency = "RUB"
            if price_node:
                raw_price = price_node.text(strip=True)
                if "$" in raw_price:
                    currency = "USD"
                elif "€" in raw_price:
                    currency = "EUR"
                p_match = _PRICE_RE.search(raw_price)
                if p_match:
                    cleaned = p_match.group(1).replace(" ", "").replace("\xa0", "").replace(",", ".")
                    try:
                        price = Decimal(cleaned)
                    except Exception:
                        price = Decimal("0.00")

            amount_node = item.css_first(".tc-amount")
            amount: int | None = None
            if amount_node:
                digits = re.sub(r"\D", "", amount_node.text(strip=True))
                if digits:
                    amount = int(digits)

            lots.append(
                ParsedLot(
                    funpay_lot_id=lot_id,
                    node_id=node_id,
                    game_id=game_id,
                    category_name=category_name,
                    title=title,
                    price=price,
                    currency=currency,
                    amount=amount,
                )
            )

    return lots


def parse_trade_game_id(html: str) -> int:
    """Извлекает game_id со страницы /lots/{node_id}/trade."""
    tree = HTMLParser(html)
    btn = tree.css_first("button.js-lot-raise")
    if btn and btn.attributes.get("data-game"):
        try:
            return int(btn.attributes["data-game"])
        except ValueError:
            return 0
    return 0
