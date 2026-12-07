"""Асинхронный HTTP-клиент FunPay на базе curl_cffi с эмуляцией TLS."""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

from curl_cffi.requests import AsyncSession, Response
from curl_cffi.requests.errors import RequestsError

from app.core.events import Event, EventBus, EventType
from app.core.exceptions import (
    AuthExpiredError,
    CloudflareBlockedError,
    FunPayError,
    NetworkError,
    RaiseCooldownError,
    RateLimitError,
)
from app.core.parsers.chats import (
    ParsedChatMessage,
    ParsedChatPreview,
    VerifiedOrderMessage,
    extract_verified_orders_from_chat,
    parse_chat_bookmarks,
    parse_chat_history,
    parse_order_quantity,
    verify_system_order_in_chat,
)
from app.core.parsers.lots import ParsedLot, parse_trade_game_id, parse_user_lots
from app.core.parsers.profile import ParsedProfile, parse_profile
from app.core.parsers.raise_lots import parse_cooldown_seconds, parse_modal_node_ids
from app.core.rate_limiter import AccountRateLimiter
from app.security.logging import mask_secrets

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class AccountConfig:
    """Конфигурация сессии одного аккаунта FunPay."""

    account_id: int
    golden_key: str
    proxy_url: str | None = None
    user_agent: str | None = None
    impersonate: str = "chrome124"
    timeout_sec: float = 20.0
    max_retries: int = 3

    def __repr__(self) -> str:
        return (
            f"AccountConfig(account_id={self.account_id}, "
            f"impersonate={self.impersonate!r}, has_proxy={bool(self.proxy_url)})"
        )


@dataclass(frozen=True, slots=True)
class RaiseResult:
    """Результат успешного автоподнятия лотов категории."""

    game_id: int
    node_id: int
    message: str
    raised_node_ids: list[int]


class FunPayClient:
    """Асинхронный клиент FunPay для одного аккаунта."""

    BASE_URL = "https://funpay.com"

    def __init__(
        self,
        config: AccountConfig,
        event_bus: EventBus,
        rate_limiter: AccountRateLimiter | None = None,
    ) -> None:
        self._config = config
        self._event_bus = event_bus
        self._rate_limiter = rate_limiter or AccountRateLimiter()
        self._session: AsyncSession | None = None

        self.profile: ParsedProfile | None = None
        self.user_id: int | None = None
        self.csrf_token: str | None = None
        self.phpsessid: str | None = None
        self._runner_tags: dict[str, str] = {}
        self._seen_chat_msgs: dict[int, int] = {}

    @property
    def account_id(self) -> int:
        return self._config.account_id

    async def __aenter__(self) -> FunPayClient:
        await self.start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def start(self) -> ParsedProfile:
        """Создает AsyncSession и выполняет первичную валидацию golden_key."""
        if self._session is None:
            headers: dict[str, str] = {
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
            }
            if self._config.user_agent:
                headers["User-Agent"] = self._config.user_agent

            proxies = (
                {"http": self._config.proxy_url, "https": self._config.proxy_url}
                if self._config.proxy_url
                else None
            )

            self._session = AsyncSession(
                impersonate=self._config.impersonate,
                headers=headers,
                proxies=proxies,
                timeout=self._config.timeout_sec,
            )
            self._session.cookies.set(
                "golden_key",
                self._config.golden_key,
                domain="funpay.com",
                path="/",
            )

        return await self.refresh_session()

    async def close(self) -> None:
        """Корректно закрывает HTTP-сессию."""
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def refresh_session(self) -> ParsedProfile:
        """Обновляет профиль, баланс и CSRF-токен с главной страницы."""
        response = await self.request("GET", "/")
        parsed = parse_profile(response.text)

        if parsed is None:
            await self._event_bus.publish(
                Event(
                    type=EventType.AUTH_EXPIRED,
                    account_id=self.account_id,
                    payload={"reason": "userId=0 or missing csrf-token"},
                )
            )
            raise AuthExpiredError(
                f"Аккаунт {self.account_id}: golden_key недействителен или истек."
            )

        self.profile = parsed
        self.user_id = parsed.user_id
        self.csrf_token = parsed.csrf_token
        self.phpsessid = response.cookies.get("PHPSESSID") or self.phpsessid

        await self._event_bus.publish(
            Event(
                type=EventType.ACCOUNT_INITIALIZED,
                account_id=self.account_id,
                payload={
                    "funpay_user_id": parsed.user_id,
                    "username": parsed.username,
                    "balance": str(parsed.balance_value),
                    "currency": parsed.currency,
                },
            )
        )
        return parsed

    async def fetch_user_lots(self) -> list[ParsedLot]:
        """Загружает и парсит список всех активных лотов текущего аккаунта."""
        if not self.user_id:
            await self.refresh_session()
        assert self.user_id is not None

        response = await self.request("GET", f"/users/{self.user_id}/")
        lots = parse_user_lots(response.text)

        node_to_game: dict[int, int] = {}
        enriched: list[ParsedLot] = []
        for lot in lots:
            game_id = lot.game_id
            if game_id == 0 and lot.node_id > 0:
                if lot.node_id not in node_to_game:
                    trade_resp = await self.request("GET", f"/lots/{lot.node_id}/trade")
                    node_to_game[lot.node_id] = parse_trade_game_id(trade_resp.text)
                game_id = node_to_game[lot.node_id]

            enriched.append(
                ParsedLot(
                    funpay_lot_id=lot.funpay_lot_id,
                    node_id=lot.node_id,
                    game_id=game_id,
                    category_name=lot.category_name,
                    title=lot.title,
                    price=lot.price,
                    currency=lot.currency,
                    amount=lot.amount,
                )
            )
        return enriched

    async def fetch_chat_history(
        self,
        chat_id: int,
        after_message_id: int = 0,
    ) -> list[ParsedChatMessage]:
        """Загружает страницу диалога /chat/?node={chat_id} и возвращает сообщения."""
        response = await self.request("GET", f"/chat/?node={chat_id}")
        return parse_chat_history(response.text, after_message_id=after_message_id)

    async def request(
        self,
        method: str,
        path: str,
        *,
        ajax: bool = False,
        **kwargs: Any,
    ) -> Response:
        """Выполняет HTTP-запрос с Rate Limiting, ретраями и обработкой ошибок."""
        if self._session is None:
            raise FunPayError("Сессия не инициализирована. Вызовите start().")

        url = path if path.startswith("http") else f"{self.BASE_URL}{path}"
        parsed_host = (urlparse(url).hostname or "").lower()
        if parsed_host != "funpay.com" and not parsed_host.endswith(".funpay.com"):
            raise FunPayError(f"Заблокирован запрос на внешний домен: {parsed_host}")
        headers = dict(kwargs.pop("headers", {}) or {})
        if ajax:
            headers.setdefault("X-Requested-With", "XMLHttpRequest")
            headers.setdefault("Accept", "application/json, text/javascript, */*; q=0.01")
            if self.csrf_token:
                headers.setdefault("X-CSRF-Token", self.csrf_token)

        last_exc: Exception | None = None

        for attempt in range(1, self._config.max_retries + 1):
            await self._rate_limiter.acquire()

            try:
                response = await self._session.request(
                    method=method,
                    url=url,
                    headers=headers,
                    **kwargs,
                )
            except RequestsError as exc:
                last_exc = NetworkError(f"Сетевая ошибка ({method} {path}): {mask_secrets(str(exc))}")
                backoff = min(2.0**attempt, 15.0)
                logger.warning(
                    "Сетевой сбой account_id=%s (%s %s), попытка %s/%s, повтор через %.1fс",
                    self.account_id,
                    method,
                    path,
                    attempt,
                    self._config.max_retries,
                    backoff,
                )
                await asyncio.sleep(backoff)
                continue

            status = response.status_code

            if status == 429:
                retry_after = self._parse_retry_after(response.headers.get("Retry-After"))
                penalty = retry_after if retry_after is not None else min(5.0 * attempt, 30.0)
                await self._rate_limiter.penalize(penalty)
                await self._event_bus.publish(
                    Event(
                        type=EventType.RATE_LIMITED,
                        account_id=self.account_id,
                        payload={"path": path, "retry_after": penalty, "attempt": attempt},
                    )
                )
                last_exc = RateLimitError(
                    f"HTTP 429 на {path} (account_id={self.account_id})",
                    retry_after=penalty,
                )
                continue

            if status == 403 and self._is_cloudflare_challenge(response):
                await self._rate_limiter.penalize(60.0)
                await self._event_bus.publish(
                    Event(
                        type=EventType.CLOUDFLARE_BLOCKED,
                        account_id=self.account_id,
                        payload={"path": path, "status": status},
                    )
                )
                raise CloudflareBlockedError(
                    f"Cloudflare заблокировал запрос ({path}) для account_id={self.account_id}."
                )

            if status in (401, 403) or self._is_login_redirect(response):
                await self._event_bus.publish(
                    Event(
                        type=EventType.AUTH_EXPIRED,
                        account_id=self.account_id,
                        payload={"path": path, "status": status},
                    )
                )
                raise AuthExpiredError(
                    f"Требуется повторная авторизация (HTTP {status}) для account_id={self.account_id}."
                )

            if status >= 500:
                last_exc = NetworkError(f"Ошибка сервера FunPay HTTP {status} на {path}")
                await asyncio.sleep(min(2.0**attempt, 15.0))
                continue

            return response

        assert last_exc is not None
        raise last_exc

    async def raise_lots(
        self,
        game_id: int,
        node_id: int,
        *,
        node_ids: list[int] | None = None,
    ) -> RaiseResult:
        """Поднимает лоты в указанной категории."""
        payload: dict[str, Any] = {
            "game_id": str(game_id),
            "node_id": str(node_id),
        }
        if node_ids:
            payload["node_ids[]"] = [str(nid) for nid in node_ids]

        response = await self.request(
            "POST",
            "/lots/raise",
            ajax=True,
            data=payload,
            headers={"Referer": f"{self.BASE_URL}/lots/{node_id}/trade"},
        )

        try:
            data: dict[str, Any] = response.json()
        except ValueError as exc:
            raise FunPayError(f"Некорректный JSON от /lots/raise: {exc}") from exc

        if data.get("modal") and not node_ids:
            modal_ids = parse_modal_node_ids(str(data["modal"]))
            if modal_ids:
                return await self.raise_lots(game_id, node_id, node_ids=modal_ids)

        msg = str(data.get("msg", "")).strip()
        if data.get("error"):
            wait_sec = parse_cooldown_seconds(msg)
            if wait_sec is not None:
                raise RaiseCooldownError(msg, wait_seconds=wait_sec)
            raise FunPayError(f"Не удалось поднять лоты (node_id={node_id}): {msg}")

        raised = node_ids or [node_id]
        result = RaiseResult(
            game_id=game_id,
            node_id=node_id,
            message=msg or "Лоты успешно подняты.",
            raised_node_ids=raised,
        )
        await self._event_bus.publish(
            Event(
                type=EventType.LOTS_RAISED,
                account_id=self.account_id,
                payload={
                    "game_id": game_id,
                    "node_id": node_id,
                    "raised_node_ids": raised,
                    "message": result.message,
                },
            )
        )
        return result

    async def verify_order_paid(self, chat_id: int, order_id: str) -> bool:
        """Проверяет на странице чата, что уведомление об оплате заказа системное."""
        response = await self.request("GET", f"/chat/?node={chat_id}")
        return verify_system_order_in_chat(response.text, order_id)

    async def fetch_verified_orders(
        self,
        chat_id: int,
        after_message_id: int = 0,
    ) -> list[VerifiedOrderMessage]:
        """Загружает страницу чата и извлекает все новые системные уведомления о заказах."""
        response = await self.request("GET", f"/chat/?node={chat_id}")
        return extract_verified_orders_from_chat(response.text, after_message_id=after_message_id)

    async def poll_runner(self) -> list[ParsedChatPreview]:
        """Опрашивает /runner/, синхронизирует реальные сообщения из чата и определяет их автора."""
        if not self.user_id or not self.csrf_token:
            await self.refresh_session()
        assert self.user_id is not None

        objects = [
            {
                "type": "chat_bookmarks",
                "id": str(self.user_id),
                "tag": self._runner_tags.get("chat_bookmarks", "0"),
                "data": False,
            },
            {
                "type": "orders_counters",
                "id": str(self.user_id),
                "tag": self._runner_tags.get("orders_counters", "0"),
                "data": False,
            },
        ]

        response = await self.request(
            "POST",
            "/runner/",
            ajax=True,
            data={
                "objects": json.dumps(objects),
                "request": "false",
                "csrf_token": self.csrf_token,
            },
            headers={"Referer": f"{self.BASE_URL}/chat/"},
        )

        try:
            data = response.json()
        except ValueError as exc:
            raise FunPayError(f"Некорректный JSON от /runner/: {exc}") from exc

        updated_chats: list[ParsedChatPreview] = []
        for obj in data.get("objects", []):
            obj_type = obj.get("type")
            if obj_type and obj.get("tag"):
                self._runner_tags[obj_type] = str(obj["tag"])

            if obj_type == "chat_bookmarks" and isinstance(obj.get("data"), dict):
                html = obj["data"].get("html", "")
                if not html:
                    continue

                previews = parse_chat_bookmarks(html)
                is_first_poll = not self._seen_chat_msgs

                if is_first_poll:
                    for chat in previews:
                        self._seen_chat_msgs[chat.chat_id] = chat.last_message_id
                    for chat in previews[:5]:
                        try:
                            history = await self.fetch_chat_history(chat.chat_id, after_message_id=0)
                            for msg in history[-15:]:
                                is_outgoing = (
                                    not msg.is_system
                                    and msg.author_id is not None
                                    and msg.author_id == self.user_id
                                )
                                await self._event_bus.publish(
                                    Event(
                                        type=EventType.NEW_MESSAGE,
                                        account_id=self.account_id,
                                        payload={
                                            "chat_id": chat.chat_id,
                                            "username": chat.username,
                                            "text": f"[Система] {msg.text}" if msg.is_system else msg.text,
                                            "message_id": msg.message_id,
                                            "is_outgoing": is_outgoing,
                                            "is_preload": True,
                                        },
                                    )
                                )
                        except Exception:
                            logger.debug("Не удалось предзагрузить чат %s", chat.chat_id)
                    continue

                for chat in previews:
                    prev_msg_id = self._seen_chat_msgs.get(chat.chat_id, 0)
                    if prev_msg_id == chat.last_message_id:
                        continue
                    self._seen_chat_msgs[chat.chat_id] = chat.last_message_id
                    updated_chats.append(chat)

                    new_messages = await self.fetch_chat_history(
                        chat.chat_id,
                        after_message_id=prev_msg_id,
                    )

                    found_real_order = False
                    for msg in new_messages:
                        is_outgoing = (
                            not msg.is_system
                            and msg.author_id is not None
                            and msg.author_id == self.user_id
                        )
                        await self._event_bus.publish(
                            Event(
                                type=EventType.NEW_MESSAGE,
                                account_id=self.account_id,
                                payload={
                                    "chat_id": chat.chat_id,
                                    "username": chat.username,
                                    "text": f"[Система] {msg.text}" if msg.is_system else msg.text,
                                    "message_id": msg.message_id,
                                    "is_outgoing": is_outgoing,
                                    "is_preload": False,
                                },
                            )
                        )

                        if msg.is_system and msg.order_id:
                            found_real_order = True
                            await self._event_bus.publish(
                                Event(
                                    type=EventType.NEW_ORDER,
                                    account_id=self.account_id,
                                    payload={
                                        "order_id": msg.order_id,
                                        "chat_id": chat.chat_id,
                                        "buyer": chat.username,
                                        "text": msg.text,
                                        "quantity": parse_order_quantity(msg.text),
                                    },
                                )
                            )

                    if chat.order_id and "оплатил заказ" in chat.last_message_text.lower() and not found_real_order:
                        logger.warning(
                            "Обнаружена попытка подделки заказа #%s от '%s' (chat_id=%s) — проигнорировано.",
                            chat.order_id,
                            chat.username,
                            chat.chat_id,
                        )

        return updated_chats

    async def send_message(self, chat_id: int, text: str) -> int:
        """Отправляет текстовое сообщение в указанный чат FunPay."""
        if not self.csrf_token:
            await self.refresh_session()

        req_payload = {
            "action": "chat_message",
            "data": {
                "node": chat_id,
                "last_message": -1,
                "content": text,
            },
        }

        response = await self.request(
            "POST",
            "/runner/",
            ajax=True,
            data={
                "objects": "[]",
                "request": json.dumps(req_payload),
                "csrf_token": self.csrf_token,
            },
            headers={"Referer": f"{self.BASE_URL}/chat/?node={chat_id}"},
        )

        try:
            data = response.json()
        except ValueError as exc:
            raise FunPayError(f"Некорректный JSON при отправке сообщения: {exc}") from exc

        resp_obj = data.get("response")
        if isinstance(resp_obj, dict) and resp_obj.get("error"):
            raise FunPayError(f"Ошибка отправки сообщения в чат {chat_id}: {resp_obj['error']}")

        return 0

    @staticmethod
    def _is_cloudflare_challenge(response: Response) -> bool:
        server = response.headers.get("server", "").lower()
        body_lower = response.text[:2048].lower()
        return (
            "cloudflare" in server
            or "cf-mitigated" in response.headers
            or "just a moment" in body_lower
            or "challenge-platform" in body_lower
        )

    @staticmethod
    def _is_login_redirect(response: Response) -> bool:
        final_url = str(getattr(response, "url", ""))
        return "/account/login" in final_url

    @staticmethod
    def _parse_retry_after(header_value: str | None) -> float | None:
        if not header_value:
            return None
        try:
            return max(1.0, float(header_value))
        except ValueError:
            return None
