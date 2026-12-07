"""Парсер чатов, полной истории сообщений и событий заказов FunPay."""

from __future__ import annotations

import re
from dataclasses import dataclass

from selectolax.lexbor import LexborHTMLParser as HTMLParser

_ORDER_ID_RE = re.compile(r"#([A-Z0-9]{8})")
_USER_ID_RE = re.compile(r"/users/(\d+)/?")
_ORDER_QTY_RE = re.compile(r"(?:,\s*|)(\d+)\s*(?:шт\.?|pcs\.?)", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class ParsedChatPreview:
    """Краткая информация о диалоге из chat_bookmarks."""

    chat_id: int
    username: str
    last_message_text: str
    last_message_id: int
    unread: bool
    order_id: str | None = None


@dataclass(frozen=True, slots=True)
class ParsedChatMessage:
    """Полное сообщение со страницы диалога /chat/?node={chat_id}."""

    message_id: int
    author_id: int | None
    author_username: str
    text: str
    is_system: bool
    order_id: str | None = None


@dataclass(frozen=True, slots=True)
class VerifiedOrderMessage:
    """Подтвержденное системное сообщение об оплате заказа из истории чата."""

    order_id: str
    full_text: str
    message_id: int
    quantity: int = 1


def parse_order_quantity(text: str, max_limit: int = 100) -> int:
    """Извлекает количество купленных товаров (например, '3 шт.' -> 3) из текста заказа FunPay."""
    matches = _ORDER_QTY_RE.findall(text)
    if not matches:
        return 1
    try:
        qty = int(matches[-1])
        return max(1, min(qty, max_limit))
    except ValueError:
        return 1


def parse_chat_bookmarks(html: str) -> list[ParsedChatPreview]:
    """Парсит HTML-блок списка чатов (chat_bookmarks) из ответа /runner/ или /chat/."""
    tree = HTMLParser(html)
    chats: list[ParsedChatPreview] = []

    for item in tree.css("a.contact-item"):
        raw_id = item.attributes.get("data-id")
        raw_msg_id = item.attributes.get("data-node-msg")
        if not raw_id or not raw_id.isdigit():
            continue

        chat_id = int(raw_id)
        last_msg_id = int(raw_msg_id) if raw_msg_id and raw_msg_id.isdigit() else 0

        name_node = item.css_first(".media-user-name")
        msg_node = item.css_first(".contact-item-message")

        username = name_node.text(strip=True) if name_node else f"user_{chat_id}"
        text = msg_node.text(strip=True) if msg_node else ""
        unread = "unread" in (item.attributes.get("class") or "")

        order_match = _ORDER_ID_RE.search(text)
        order_id = order_match.group(1) if order_match else None

        chats.append(
            ParsedChatPreview(
                chat_id=chat_id,
                username=username,
                last_message_text=text,
                last_message_id=last_msg_id,
                unread=unread,
                order_id=order_id,
            )
        )

    return chats


def parse_chat_history(html: str, after_message_id: int = 0) -> list[ParsedChatMessage]:
    """Парсит историю сообщений со страницы /chat/?node={chat_id}.

    Корректно обрабатывает группировку сообщений FunPay (когда несколько сообщений
    подряд от одного автора идут без повторного блока .chat-msg-author-link).
    """
    tree = HTMLParser(html)
    messages: list[ParsedChatMessage] = []

    last_author_id: int | None = None
    last_author_name: str = ""

    for msg in tree.css(".chat-msg-item"):
        raw_id = msg.attributes.get("id") or ""
        msg_id = 0
        if raw_id.startswith("message-"):
            num_part = raw_id.replace("message-", "")
            if num_part.isdigit():
                msg_id = int(num_part)

        if msg_id <= 0:
            continue

        classes = msg.attributes.get("class") or ""
        alert_node = msg.css_first(".alert.alert-with-icon, .alert-info, .chat-msg-sys")
        is_system = "chat-msg-sys" in classes or alert_node is not None

        if is_system:
            text = msg.text(separator=" ", strip=True)
            order_id: str | None = None
            order_link = msg.css_first('a[href*="/orders/"]')
            if "оплатил заказ" in text.lower():
                m = _ORDER_ID_RE.search(text)
                if m:
                    candidate = m.group(1).upper()
                    if order_link is None or candidate in (order_link.attributes.get("href") or "").upper():
                        order_id = candidate

            if after_message_id <= 0 or msg_id > after_message_id:
                messages.append(
                    ParsedChatMessage(
                        message_id=msg_id,
                        author_id=0,
                        author_username="FunPay",
                        text=text,
                        is_system=True,
                        order_id=order_id,
                    )
                )
            continue

        author_link = msg.css_first(".chat-msg-author-link")
        if author_link is not None:
            href = author_link.attributes.get("href") or ""
            u_match = _USER_ID_RE.search(href)
            last_author_id = int(u_match.group(1)) if u_match else None
            last_author_name = author_link.text(strip=True)

        text_node = msg.css_first(".chat-msg-text")
        if text_node is not None:
            text = text_node.text(strip=True)
        else:
            img_link = msg.css_first("a.chat-img-link")
            text = (img_link.attributes.get("href") or "[Изображение]") if img_link else ""

        if not text:
            continue

        if after_message_id <= 0 or msg_id > after_message_id:
            messages.append(
                ParsedChatMessage(
                    message_id=msg_id,
                    author_id=last_author_id,
                    author_username=last_author_name,
                    text=text,
                    is_system=False,
                    order_id=None,
                )
            )

    return messages


def extract_verified_orders_from_chat(
    html: str,
    after_message_id: int = 0,
) -> list[VerifiedOrderMessage]:
    """Извлекает подтвержденные системные сообщения об оплате заказов вместе с количеством штук."""
    parsed = parse_chat_history(html, after_message_id=after_message_id)
    return [
        VerifiedOrderMessage(
            order_id=m.order_id,
            full_text=m.text,
            message_id=m.message_id,
            quantity=parse_order_quantity(m.text),
        )
        for m in parsed
        if m.is_system and m.order_id
    ]


def verify_system_order_in_chat(html: str, order_id: str) -> bool:
    """Обратная совместимость: проверяет конкретный order_id в HTML чата."""
    target = order_id.upper()
    return any(o.order_id == target for o in extract_verified_orders_from_chat(html))
