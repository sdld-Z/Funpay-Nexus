"""Изолированный парсер рынка конкурентов, формы редактирования лота и алгоритм Anti-Bait."""

from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
from statistics import median

from selectolax.lexbor import LexborHTMLParser as HTMLParser

_PRICE_RE = re.compile(r"([\d\s.,]+)")
_USER_ID_RE = re.compile(r"/users/(\d+)/?")


@dataclass(frozen=True, slots=True)
class CompetitorOffer:
    """Предложение конкурента со страницы категории /lots/{node_id}/."""

    seller_username: str
    seller_id: int | None
    title: str
    price: Decimal
    amount: int | None
    is_online: bool


def parse_category_competitors(html: str) -> list[CompetitorOffer]:
    """Парсит все предложения продавцов со страницы категории /lots/{node_id}/."""
    tree = HTMLParser(html)
    offers: list[CompetitorOffer] = []

    for item in tree.css("a.tc-item"):
        desc_node = item.css_first(".tc-desc-text")
        title = desc_node.text(strip=True) if desc_node else ""

        user_node = item.css_first(".media-user-name")
        username = user_node.text(strip=True) if user_node else ""

        seller_id: int | None = None
        avatar_node = item.css_first(".avatar-photo")
        if avatar_node:
            data_href = avatar_node.attributes.get("data-href") or ""
            m = _USER_ID_RE.search(data_href)
            if m:
                seller_id = int(m.group(1))

        item_classes = item.attributes.get("class") or ""
        media_user = item.css_first(".media-user")
        media_classes = (media_user.attributes.get("class") or "") if media_user else ""
        is_online = "online" in item_classes or "online" in media_classes

        price_node = item.css_first(".tc-price")
        price = Decimal("0.00")
        if price_node:
            raw_price = price_node.attributes.get("data-s") or price_node.text(strip=True)
            p_match = _PRICE_RE.search(raw_price)
            if p_match:
                cleaned = p_match.group(1).replace(" ", "").replace("\xa0", "").replace(",", ".")
                try:
                    price = Decimal(cleaned)
                except Exception:
                    price = Decimal("0.00")

        if price <= Decimal("0.00"):
            continue

        amount_node = item.css_first(".tc-amount")
        amount: int | None = None
        if amount_node:
            digits = re.sub(r"\D", "", amount_node.text(strip=True))
            if digits:
                amount = int(digits)

        offers.append(
            CompetitorOffer(
                seller_username=username,
                seller_id=seller_id,
                title=title,
                price=price,
                amount=amount,
                is_online=is_online,
            )
        )

    return offers


def parse_offer_edit_form(html: str) -> dict[str, str]:
    """Извлекает все поля формы редактирования лота со страницы /lots/offerEdit."""
    tree = HTMLParser(html)
    form = tree.css_first("form.form-offer-editor") or tree.css_first("form")
    if form is None:
        return {}

    fields: dict[str, str] = {}
    for inp in form.css("input"):
        name = inp.attributes.get("name")
        if not name:
            continue
        inp_type = (inp.attributes.get("type") or "text").lower()
        if inp_type in ("checkbox", "radio"):
            if "checked" in inp.attributes:
                fields[name] = inp.attributes.get("value") or "on"
        else:
            fields[name] = inp.attributes.get("value") or ""

    for sel in form.css("select"):
        name = sel.attributes.get("name")
        if not name:
            continue
        selected = sel.css_first("option[selected]") or sel.css_first("option")
        if selected is not None:
            fields[name] = selected.attributes.get("value") or ""

    for ta in form.css("textarea"):
        name = ta.attributes.get("name")
        if not name:
            continue
        fields[name] = ta.text() or ""

    return fields


def calculate_smart_price(
    offers: list[CompetitorOffer],
    *,
    our_usernames: set[str],
    our_user_ids: set[int],
    min_price: Decimal,
    max_price: Decimal,
    step: Decimal = Decimal("0.01"),
    keyword_filter: str = "",
    only_online: bool = True,
    ignore_single_stock: bool = True,
    max_drop_percent: int = 40,
) -> tuple[Decimal, str]:
    """Вычисляет оптимальную цену с защитой от демпинг-ловушек (Anti-Bait) и возвратом цены вверх."""
    kw = keyword_filter.strip().lower()
    our_names_lower = {u.lower() for u in our_usernames if u}

    filtered: list[CompetitorOffer] = []
    for o in offers:
        if o.seller_id is not None and o.seller_id in our_user_ids:
            continue
        if o.seller_username and o.seller_username.lower() in our_names_lower:
            continue
        if only_online and not o.is_online:
            continue
        if kw and kw not in o.title.lower():
            continue
        if ignore_single_stock and o.amount is not None and o.amount <= 1:
            continue
        if o.price < min_price:
            # Игнорируем камикадзе, торгующих ниже нашего жесткого порога min_price
            continue
        filtered.append(o)

    if not filtered:
        return max_price.quantize(Decimal("0.01")), "Конкурентов нет -> возврат на max_price"

    filtered.sort(key=lambda x: x.price)

    # Anti-Bait фильтр по медиане топ-5 конкурентов (защита от резкого фейкового обвала)
    if len(filtered) >= 3 and 5 <= max_drop_percent <= 90:
        top_prices = [float(x.price) for x in filtered[:5]]
        med_price = Decimal(str(median(top_prices)))
        threshold = med_price * Decimal(str((100 - max_drop_percent) / 100.0))
        safe_filtered = [x for x in filtered if x.price >= threshold]
        if safe_filtered:
            filtered = safe_filtered

    best = filtered[0]
    raw_target = best.price - step
    clamped = max(min_price, min(max_price, raw_target)).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP
    )
    reason = f"Под конкурента {best.seller_username or 'ID'} ({best.price}) -> {clamped}"
    return clamped, reason
