"""REST API эндпоинты FunPay Nexus v1 с защитой мастер-паролем."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from decimal import Decimal

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, Field, field_validator
from sqlalchemy import Integer, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    Account,
    AutoDeliveryRule,
    AutoReplyRule,
    BlacklistEntry,
    CarouselGroup,
    ChatMessage,
    Lot,
    RepricerRule,
    StockItem,
    TelegramConfig,
)
from app.db.session import get_db
from app.security.logging import live_log_handler
from app.security.vault import VaultManager
from app.services.account_manager import AccountManager
from app.services.inbox_delivery import InboxDeliveryService
from app.services.repricer import SmartRepricerService, create_min_price_seal, verify_min_price_seal
import hashlib
import json
from app.services.carousel_and_stock import SmartCarouselService, ZeroRefundStockSyncService
from app.services.telegram_bridge import TelegramBridgeService

router = APIRouter(prefix="/api/v1", tags=["v1"])
SESSION_COOKIE = "nexus_session"
_auth_lock = asyncio.Lock()


def require_auth(request: Request) -> None:
    """Проверяет, что хранилище разблокировано и сессия валидна."""
    vault: VaultManager = request.app.state.vault
    token = request.cookies.get(SESSION_COOKIE)
    if not vault.verify_session(token):
        raise HTTPException(status_code=401, detail="Требуется разблокировка мастер-паролем.")


class MasterPasswordIn(BaseModel):
    password: str = Field(..., min_length=1, max_length=256)


class AccountCreateIn(BaseModel):
    label: str = Field(..., min_length=1, max_length=120)
    golden_key: str = Field(..., min_length=16, max_length=128)
    proxy_url: str | None = None
    impersonate_profile: str = Field(default="chrome124", max_length=40)
    auto_raise_enabled: bool = True

    @field_validator("proxy_url")
    @classmethod
    def validate_proxy_scheme(cls, v: str | None) -> str | None:
        if v and v.strip():
            v = v.strip()
            if not v.startswith(("http://", "https://", "socks5://", "socks5h://", "socks4://")):
                raise ValueError(
                    "Прокси должен начинаться с http://, https://, socks5://, socks5h:// или socks4://"
                )
        return v


class AccountOut(BaseModel):
    id: int
    label: str
    funpay_user_id: int | None
    username: str | None
    has_proxy: bool
    impersonate_profile: str
    status: str
    last_error: str | None
    balance: Decimal
    currency: str
    auto_raise_enabled: bool
    last_sync_at: datetime | None


class LotOut(BaseModel):
    id: int
    account_id: int
    funpay_lot_id: int
    game_id: int
    node_id: int
    category_name: str
    title: str
    price: Decimal
    currency: str
    amount: int | None


class SendMessageIn(BaseModel):
    text: str = Field(..., min_length=1, max_length=2000)
    username: str = ""


class StockBulkAddIn(BaseModel):
    group_name: str = Field(..., min_length=1, max_length=120)
    items: list[str] = Field(..., min_length=1)
    cost_price: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0.00"))
    sell_price: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0.00"))


class RuleCreateIn(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    match_keyword: str = Field(..., min_length=1, max_length=200)
    stock_group: str = Field(..., min_length=1, max_length=120)
    message_template: str = Field(
        default="Спасибо за покупку! Ваш товар:\n{item}",
        min_length=1,
        max_length=2000,
    )


class AutoReplyCreateIn(BaseModel):
    trigger_word: str = Field(..., min_length=1, max_length=200)
    match_mode: str = Field(default="contains", pattern="^(exact|contains)$")
    reply_text: str = Field(..., min_length=1, max_length=2000)


class BlacklistCreateIn(BaseModel):
    username: str = Field(..., min_length=1, max_length=120)
    reason: str = Field(default="Неадекватный покупатель / скам", max_length=300)


class TelegramConfigIn(BaseModel):
    bot_token: str | None = Field(default=None, max_length=120)
    admin_chat_id: int
    enabled: bool = True
    notify_messages: bool = True
    notify_orders: bool = True
    notify_alerts: bool = True


async def _ensure_manager_started(request: Request) -> AccountManager:
    if request.app.state.account_manager is None:
        vault: VaultManager = request.app.state.vault
        manager = AccountManager(
            event_bus=request.app.state.event_bus,
            crypto=vault.crypto,
        )
        request.app.state.inbox_service = InboxDeliveryService(
            event_bus=request.app.state.event_bus,
            crypto=vault.crypto,
            account_manager=manager,
        )
        app = request.app

        async def _emergency_lock() -> None:
            if getattr(app.state, "inbox_service", None) is not None:
                app.state.inbox_service.stop()
                app.state.inbox_service = None
            if getattr(app.state, "account_manager", None) is not None:
                await app.state.account_manager.stop()
                app.state.account_manager = None
            await app.state.ws_hub.close_all()
            app.state.vault.lock()
            if getattr(app.state, "telegram_bridge", None) is not None:
                await app.state.telegram_bridge.stop()
                app.state.telegram_bridge = None

        tg_bridge = TelegramBridgeService(
            event_bus=request.app.state.event_bus,
            crypto=vault.crypto,
            account_manager=manager,
            on_emergency_lock=_emergency_lock,
        )
        await tg_bridge.start()
        request.app.state.telegram_bridge = tg_bridge
        repricer = SmartRepricerService(
            event_bus=request.app.state.event_bus,
            crypto=vault.crypto,
            account_manager=manager,
        )
        await repricer.start()
        request.app.state.repricer_service = repricer
        stock_sync = ZeroRefundStockSyncService(event_bus=request.app.state.event_bus, account_manager=manager)
        request.app.state.stock_sync_service = stock_sync
        carousel = SmartCarouselService(account_manager=manager)
        await carousel.start()
        request.app.state.carousel_service = carousel
        await manager.start()
        request.app.state.account_manager = manager
    return request.app.state.account_manager


def _set_session_cookie(response: Response, token: str) -> None:
    response.set_cookie(
        key=SESSION_COOKIE,
        value=token,
        httponly=True,
        samesite="strict",
        path="/",
    )


@router.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok", "app": "FunPay Nexus", "version": "1.0.0"}


@router.get("/auth/status")
async def auth_status(request: Request) -> dict[str, bool]:
    vault: VaultManager = request.app.state.vault
    token = request.cookies.get(SESSION_COOKIE)
    return {
        "initialized": vault.is_initialized,
        "unlocked": vault.is_unlocked,
        "authenticated": vault.verify_session(token),
    }


@router.post("/auth/setup")
async def auth_setup(
    payload: MasterPasswordIn,
    request: Request,
    response: Response,
) -> dict[str, str]:
    vault: VaultManager = request.app.state.vault
    async with _auth_lock:
        try:
            token = await asyncio.to_thread(vault.setup, payload.password)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    await _ensure_manager_started(request)
    _set_session_cookie(response, token)
    return {"status": "unlocked"}


@router.post("/auth/unlock")
async def auth_unlock(
    payload: MasterPasswordIn,
    request: Request,
    response: Response,
) -> dict[str, str]:
    vault: VaultManager = request.app.state.vault
    async with _auth_lock:
        try:
            token = await asyncio.to_thread(vault.unlock, payload.password)
        except ValueError as exc:
            raise HTTPException(status_code=401, detail=str(exc)) from exc

    await _ensure_manager_started(request)
    _set_session_cookie(response, token)
    return {"status": "unlocked"}


@router.post("/auth/lock", dependencies=[Depends(require_auth)])
async def auth_lock(request: Request, response: Response) -> dict[str, str]:
    if getattr(request.app.state, "carousel_service", None) is not None:
        await request.app.state.carousel_service.stop()
        request.app.state.carousel_service = None
    if getattr(request.app.state, "stock_sync_service", None) is not None:
        request.app.state.stock_sync_service.stop()
        request.app.state.stock_sync_service = None
    if getattr(request.app.state, "repricer_service", None) is not None:
        await request.app.state.repricer_service.stop()
        request.app.state.repricer_service = None
    if getattr(request.app.state, "telegram_bridge", None) is not None:
        await request.app.state.telegram_bridge.stop()
        request.app.state.telegram_bridge = None
    if getattr(request.app.state, "inbox_service", None) is not None:
        request.app.state.inbox_service.stop()
        request.app.state.inbox_service = None
    if request.app.state.account_manager is not None:
        await request.app.state.account_manager.stop()
        request.app.state.account_manager = None
    await request.app.state.ws_hub.close_all()
    request.app.state.vault.lock()
    response.delete_cookie(SESSION_COOKIE, path="/")
    return {"status": "locked"}


@router.get("/accounts", response_model=list[AccountOut], dependencies=[Depends(require_auth)])
async def list_accounts(db: AsyncSession = Depends(get_db)) -> list[AccountOut]:
    rows = (await db.execute(select(Account).order_by(Account.id.asc()))).scalars().all()
    return [
        AccountOut(
            id=a.id,
            label=a.label,
            funpay_user_id=a.funpay_user_id,
            username=a.username,
            has_proxy=bool(a.proxy_url_enc),
            impersonate_profile=a.impersonate_profile,
            status=a.status,
            last_error=a.last_error,
            balance=a.balance,
            currency=a.currency,
            auto_raise_enabled=a.auto_raise_enabled,
            last_sync_at=a.last_sync_at,
        )
        for a in rows
    ]


@router.post("/accounts", response_model=AccountOut, dependencies=[Depends(require_auth)])
async def create_account(
    payload: AccountCreateIn,
    request: Request,
    db: AsyncSession = Depends(get_db),
) -> AccountOut:
    crypto = request.app.state.vault.crypto
    manager = await _ensure_manager_started(request)

    account = Account(
        label=payload.label.strip(),
        golden_key_enc=crypto.encrypt(payload.golden_key.strip()),
        proxy_url_enc=crypto.encrypt(payload.proxy_url.strip())
        if payload.proxy_url and payload.proxy_url.strip()
        else None,
        impersonate_profile=payload.impersonate_profile.strip() or "chrome124",
        auto_raise_enabled=payload.auto_raise_enabled,
        status="pending",
    )
    db.add(account)
    await db.commit()
    await db.refresh(account)

    await manager.sync_account(account.id)
    await db.refresh(account)

    return AccountOut(
        id=account.id,
        label=account.label,
        funpay_user_id=account.funpay_user_id,
        username=account.username,
        has_proxy=bool(account.proxy_url_enc),
        impersonate_profile=account.impersonate_profile,
        status=account.status,
        last_error=account.last_error,
        balance=account.balance,
        currency=account.currency,
        auto_raise_enabled=account.auto_raise_enabled,
        last_sync_at=account.last_sync_at,
    )


@router.delete("/accounts/{account_id}", dependencies=[Depends(require_auth)])
async def delete_account(
    account_id: int,
    request: Request,
    db: AsyncSession = Depends(get_db),
) -> dict[str, str]:
    account = await db.get(Account, account_id)
    if account is None:
        raise HTTPException(status_code=404, detail="Аккаунт не найден")

    manager = await _ensure_manager_started(request)
    await manager.remove_client(account_id)
    await db.delete(account)
    await db.commit()
    return {"status": "deleted"}


@router.post("/accounts/{account_id}/sync", dependencies=[Depends(require_auth)])
async def sync_account(account_id: int, request: Request) -> dict[str, object]:
    manager = await _ensure_manager_started(request)
    try:
        return await manager.sync_account(account_id)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.post("/accounts/{account_id}/raise", dependencies=[Depends(require_auth)])
async def raise_account_lots(account_id: int, request: Request) -> dict[str, object]:
    manager = await _ensure_manager_started(request)
    messages = await manager.raise_account_lots(account_id, force=True)
    return {"messages": messages}


@router.post("/accounts/{account_id}/toggle-auto-raise", dependencies=[Depends(require_auth)])
async def toggle_auto_raise(
    account_id: int,
    db: AsyncSession = Depends(get_db),
) -> dict[str, bool]:
    account = await db.get(Account, account_id)
    if account is None:
        raise HTTPException(status_code=404, detail="Аккаунт не найден")
    account.auto_raise_enabled = not account.auto_raise_enabled
    await db.commit()
    return {"auto_raise_enabled": account.auto_raise_enabled}


@router.get("/lots", response_model=list[LotOut], dependencies=[Depends(require_auth)])
async def list_lots(
    account_id: int | None = None,
    db: AsyncSession = Depends(get_db),
) -> list[LotOut]:
    stmt = select(Lot).order_by(Lot.account_id.asc(), Lot.category_name.asc(), Lot.id.asc())
    if account_id is not None:
        stmt = stmt.where(Lot.account_id == account_id)
    rows = (await db.execute(stmt)).scalars().all()
    return [
        LotOut(
            id=lot.id,
            account_id=lot.account_id,
            funpay_lot_id=lot.funpay_lot_id,
            game_id=lot.game_id,
            node_id=lot.node_id,
            category_name=lot.category_name,
            title=lot.title,
            price=lot.price,
            currency=lot.currency,
            amount=lot.amount,
        )
        for lot in rows
    ]


@router.get("/logs", dependencies=[Depends(require_auth)])
async def get_recent_logs() -> list[dict[str, object]]:
    return list(live_log_handler.buffer)


@router.get("/chats", dependencies=[Depends(require_auth)])
async def list_chat_messages(
    limit: int = 300,
    db: AsyncSession = Depends(get_db),
) -> list[dict[str, object]]:
    rows = (
        (
            await db.execute(
                select(ChatMessage).order_by(ChatMessage.id.desc()).limit(limit)
            )
        )
        .scalars()
        .all()
    )
    return [
        {
            "id": m.id,
            "account_id": m.account_id,
            "chat_id": m.chat_id,
            "username": m.username,
            "funpay_message_id": m.funpay_message_id,
            "is_outgoing": m.is_outgoing,
            "text": m.text,
            "created_at": m.created_at.isoformat(),
        }
        for m in reversed(rows)
    ]


@router.post("/chats/{account_id}/{chat_id}/sync", dependencies=[Depends(require_auth)])
async def sync_chat_dialog(
    account_id: int,
    chat_id: int,
    request: Request,
    username: str = "",
) -> dict[str, object]:
    manager = await _ensure_manager_started(request)
    try:
        count = await manager.sync_chat_dialog(account_id, chat_id, username=username)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"status": "synced", "messages_count": count}


@router.post("/chats/{account_id}/{chat_id}/send", dependencies=[Depends(require_auth)])
async def send_chat_reply(
    account_id: int,
    chat_id: int,
    payload: SendMessageIn,
    request: Request,
) -> dict[str, str]:
    manager = await _ensure_manager_started(request)
    try:
        await manager.send_chat_message(
            account_id=account_id,
            chat_id=chat_id,
            text=payload.text.strip(),
            username=payload.username,
        )
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"status": "sent"}


@router.get("/stock", dependencies=[Depends(require_auth)])
async def list_stock_summary(db: AsyncSession = Depends(get_db)) -> list[dict[str, object]]:
    stmt = (
        select(
            StockItem.group_name,
            func.count(StockItem.id).label("total"),
            func.sum(StockItem.is_used.cast(Integer)).label("used"),
        )
        .group_by(StockItem.group_name)
        .order_by(StockItem.group_name.asc())
    )
    rows = (await db.execute(stmt)).all()
    return [
        {
            "group_name": r.group_name,
            "total": r.total,
            "used": int(r.used or 0),
            "available": r.total - int(r.used or 0),
        }
        for r in rows
    ]


@router.post("/stock", dependencies=[Depends(require_auth)])
async def add_stock_items(
    payload: StockBulkAddIn,
    request: Request,
    db: AsyncSession = Depends(get_db),
) -> dict[str, int]:
    crypto = request.app.state.vault.crypto
    group = payload.group_name.strip()
    added = 0
    for raw in payload.items:
        line = raw.strip()
        if not line:
            continue
        db.add(StockItem(group_name=group, content_enc=crypto.encrypt(line), cost_price=payload.cost_price, sell_price=payload.sell_price))
        added += 1
    await db.commit()
    await _ensure_manager_started(request)
    sync_svc = getattr(request.app.state, "stock_sync_service", None)
    if sync_svc is not None:
        asyncio.create_task(sync_svc.sync_stock_to_funpay(target_group=group))
    return {"added": added}


@router.get("/rules", dependencies=[Depends(require_auth)])
async def list_rules(db: AsyncSession = Depends(get_db)) -> list[dict[str, object]]:
    rows = (await db.execute(select(AutoDeliveryRule).order_by(AutoDeliveryRule.id.asc()))).scalars().all()
    return [
        {
            "id": r.id,
            "name": r.name,
            "match_keyword": r.match_keyword,
            "stock_group": r.stock_group,
            "message_template": r.message_template,
            "enabled": r.enabled,
        }
        for r in rows
    ]


@router.post("/rules", dependencies=[Depends(require_auth)])
async def create_rule(
    payload: RuleCreateIn,
    db: AsyncSession = Depends(get_db),
) -> dict[str, object]:
    rule = AutoDeliveryRule(
        name=payload.name.strip(),
        match_keyword=payload.match_keyword.strip(),
        stock_group=payload.stock_group.strip(),
        message_template=payload.message_template.strip(),
    )
    db.add(rule)
    await db.commit()
    await db.refresh(rule)
    return {"id": rule.id, "status": "created"}


@router.delete("/rules/{rule_id}", dependencies=[Depends(require_auth)])
async def delete_rule(rule_id: int, db: AsyncSession = Depends(get_db)) -> dict[str, str]:
    rule = await db.get(AutoDeliveryRule, rule_id)
    if rule is None:
        raise HTTPException(status_code=404, detail="Правило не найдено")
    await db.delete(rule)
    await db.commit()
    return {"status": "deleted"}


@router.get("/auto-replies", dependencies=[Depends(require_auth)])
async def list_auto_replies(db: AsyncSession = Depends(get_db)) -> list[dict[str, object]]:
    rows = (await db.execute(select(AutoReplyRule).order_by(AutoReplyRule.id.asc()))).scalars().all()
    return [
        {
            "id": r.id,
            "trigger_word": r.trigger_word,
            "match_mode": r.match_mode,
            "reply_text": r.reply_text,
            "enabled": r.enabled,
        }
        for r in rows
    ]


@router.post("/auto-replies", dependencies=[Depends(require_auth)])
async def create_auto_reply(
    payload: AutoReplyCreateIn,
    db: AsyncSession = Depends(get_db),
) -> dict[str, object]:
    rule = AutoReplyRule(
        trigger_word=payload.trigger_word.strip(),
        match_mode=payload.match_mode,
        reply_text=payload.reply_text.strip(),
    )
    db.add(rule)
    await db.commit()
    await db.refresh(rule)
    return {"id": rule.id, "status": "created"}


@router.delete("/auto-replies/{rule_id}", dependencies=[Depends(require_auth)])
async def delete_auto_reply(rule_id: int, db: AsyncSession = Depends(get_db)) -> dict[str, str]:
    rule = await db.get(AutoReplyRule, rule_id)
    if rule is None:
        raise HTTPException(status_code=404, detail="Правило автоответа не найдено")
    await db.delete(rule)
    await db.commit()
    return {"status": "deleted"}


@router.get("/blacklist", dependencies=[Depends(require_auth)])
async def list_blacklist(db: AsyncSession = Depends(get_db)) -> list[dict[str, object]]:
    rows = (await db.execute(select(BlacklistEntry).order_by(BlacklistEntry.id.desc()))).scalars().all()
    return [
        {
            "id": b.id,
            "username": b.username,
            "reason": b.reason,
            "created_at": b.created_at.isoformat(),
        }
        for b in rows
    ]


@router.post("/blacklist", dependencies=[Depends(require_auth)])
async def add_to_blacklist(
    payload: BlacklistCreateIn,
    db: AsyncSession = Depends(get_db),
) -> dict[str, object]:
    uname = payload.username.strip()
    existing = (
        await db.execute(
            select(BlacklistEntry).where(func.lower(BlacklistEntry.username) == uname.lower()).limit(1)
        )
    ).scalar_one_or_none()
    if existing is not None:
        existing.reason = payload.reason.strip() or existing.reason
        await db.commit()
        return {"id": existing.id, "status": "updated"}

    entry = BlacklistEntry(
        username=uname,
        reason=payload.reason.strip() or "Добавлен вручную",
    )
    db.add(entry)
    await db.commit()
    await db.refresh(entry)
    return {"id": entry.id, "status": "created"}


@router.delete("/blacklist/{entry_id}", dependencies=[Depends(require_auth)])
async def remove_from_blacklist(entry_id: int, db: AsyncSession = Depends(get_db)) -> dict[str, str]:
    entry = await db.get(BlacklistEntry, entry_id)
    if entry is None:
        raise HTTPException(status_code=404, detail="Запись в ЧС не найдена")
    await db.delete(entry)
    await db.commit()
    return {"status": "deleted"}


@router.get("/deliveries", dependencies=[Depends(require_auth)])
async def list_deliveries(
    request: Request,
    limit: int = 200,
    db: AsyncSession = Depends(get_db),
) -> list[dict[str, object]]:
    crypto = request.app.state.vault.crypto
    rows = (
        (
            await db.execute(
                select(StockItem)
                .where(StockItem.is_used.is_(True))
                .order_by(StockItem.delivered_at.desc(), StockItem.id.desc())
                .limit(limit)
            )
        )
        .scalars()
        .all()
    )
    result: list[dict[str, object]] = []
    for item in rows:
        try:
            decrypted = crypto.decrypt(item.content_enc)
        except Exception:
            decrypted = "[Ошибка расшифровки]"
        result.append(
            {
                "id": item.id,
                "order_id": item.delivered_order_id or "—",
                "buyer": item.delivered_buyer or "—",
                "account_id": item.delivered_account_id,
                "group_name": item.group_name,
                "item_content": decrypted,
                "cost_price": str(item.cost_price or Decimal("0.00")),
                "sell_price": str(item.sell_price or Decimal("0.00")),
                "net_profit": str((item.sell_price or Decimal("0.00")) - (item.cost_price or Decimal("0.00"))),
                "delivered_at": item.delivered_at.isoformat() if item.delivered_at else "",
            }
        )
    return result


@router.get("/telegram", dependencies=[Depends(require_auth)])
async def get_telegram_config(db: AsyncSession = Depends(get_db)) -> dict[str, object]:
    """Возвращает настройки Telegram-моста БЕЗ раскрытия самого токена бота."""
    cfg = (
        await db.execute(select(TelegramConfig).order_by(TelegramConfig.id.asc()).limit(1))
    ).scalar_one_or_none()
    if cfg is None:
        return {
            "configured": False,
            "has_token": False,
            "admin_chat_id": "",
            "enabled": False,
            "notify_messages": True,
            "notify_orders": True,
            "notify_alerts": True,
        }
    return {
        "configured": True,
        "has_token": bool(cfg.bot_token_enc),
        "admin_chat_id": cfg.admin_chat_id,
        "enabled": cfg.enabled,
        "notify_messages": cfg.notify_messages,
        "notify_orders": cfg.notify_orders,
        "notify_alerts": cfg.notify_alerts,
    }


@router.post("/telegram", dependencies=[Depends(require_auth)])
async def save_telegram_config(
    payload: TelegramConfigIn,
    request: Request,
    db: AsyncSession = Depends(get_db),
) -> dict[str, str]:
    crypto = request.app.state.vault.crypto
    await _ensure_manager_started(request)

    cfg = (
        await db.execute(select(TelegramConfig).order_by(TelegramConfig.id.asc()).limit(1))
    ).scalar_one_or_none()

    raw_token = (payload.bot_token or "").strip()
    if cfg is None:
        if not raw_token:
            raise HTTPException(status_code=400, detail="Укажите токен Telegram-бота при первой настройке.")
        cfg = TelegramConfig(
            bot_token_enc=crypto.encrypt(raw_token),
            admin_chat_id=payload.admin_chat_id,
            enabled=payload.enabled,
            notify_messages=payload.notify_messages,
            notify_orders=payload.notify_orders,
            notify_alerts=payload.notify_alerts,
        )
        db.add(cfg)
    else:
        if raw_token:
            cfg.bot_token_enc = crypto.encrypt(raw_token)
        cfg.admin_chat_id = payload.admin_chat_id
        cfg.enabled = payload.enabled
        cfg.notify_messages = payload.notify_messages
        cfg.notify_orders = payload.notify_orders
        cfg.notify_alerts = payload.notify_alerts
        cfg.updated_at = datetime.now(timezone.utc)

    await db.commit()
    return {"status": "saved"}


@router.post("/telegram/test", dependencies=[Depends(require_auth)])
async def test_telegram_bridge(request: Request) -> dict[str, str]:
    await _ensure_manager_started(request)
    bridge: TelegramBridgeService | None = getattr(request.app.state, "telegram_bridge", None)
    if bridge is None:
        raise HTTPException(status_code=400, detail="Telegram-мост не инициализирован.")
    ok = await bridge.send_telegram_message(
        "🚀 FunPay Nexus: Тестовое соединение успешно установлено!"
        "Вы можете отвечать покупателям свайпом (Reply) прямо на уведомления о сообщениях или использовать команду /status."
    )
    if not ok:
        raise HTTPException(
            status_code=400,
            detail="Не удалось отправить сообщение. Проверьте токен бота, ваш Chat ID и убедитесь, что вы нажали /start в боте.",
        )
    return {"status": "sent"}


class RepricerRuleCreateIn(BaseModel):
    lot_db_id: int
    master_password: str = Field(..., min_length=1, max_length=256)
    min_price: Decimal = Field(..., gt=Decimal("0.00"))
    max_price: Decimal = Field(..., gt=Decimal("0.00"))
    step: Decimal = Field(default=Decimal("0.01"), gt=Decimal("0.00"))
    keyword_filter: str = Field(default="", max_length=200)
    only_online: bool = True
    ignore_single_stock: bool = True
    max_drop_percent: int = Field(default=40, ge=5, le=90)
    sync_stock_group: str | None = Field(default=None, max_length=120)


@router.get("/repricer", dependencies=[Depends(require_auth)])
async def list_repricer_rules(
    request: Request,
    db: AsyncSession = Depends(get_db),
) -> list[dict[str, object]]:
    crypto = request.app.state.vault.crypto
    rows = (await db.execute(select(RepricerRule).order_by(RepricerRule.id.asc()))).scalars().all()
    return [
        {
            "id": r.id,
            "account_id": r.account_id,
            "funpay_lot_id": r.funpay_lot_id,
            "node_id": r.node_id,
            "lot_title": r.lot_title,
            "keyword_filter": r.keyword_filter,
            "min_price": str(r.min_price),
            "max_price": str(r.max_price),
            "step": str(r.step),
            "seal_valid": verify_min_price_seal(crypto, r),
            "only_online": r.only_online,
            "ignore_single_stock": r.ignore_single_stock,
            "max_drop_percent": r.max_drop_percent,
            "sync_stock_group": r.sync_stock_group or "",
            "last_price": str(r.last_price) if r.last_price is not None else "—",
            "last_status": r.last_status,
            "enabled": r.enabled,
        }
        for r in rows
    ]


@router.post("/repricer", dependencies=[Depends(require_auth)])
async def create_repricer_rule(
    payload: RepricerRuleCreateIn,
    request: Request,
    db: AsyncSession = Depends(get_db),
) -> dict[str, object]:
    vault: VaultManager = request.app.state.vault
    is_valid_pw = await asyncio.to_thread(vault.verify_password, payload.master_password)
    if not is_valid_pw:
        raise HTTPException(
            status_code=403,
            detail="Неверный мастер-пароль! Изменение или установка min_price заблокированы.",
        )

    if payload.min_price > payload.max_price:
        raise HTTPException(status_code=400, detail="min_price не может быть больше max_price.")

    lot = await db.get(Lot, payload.lot_db_id)
    if lot is None:
        raise HTTPException(status_code=404, detail="Выбранный лот не найден в базе.")

    seal = create_min_price_seal(
        vault.crypto,
        account_id=lot.account_id,
        funpay_lot_id=lot.funpay_lot_id,
        min_price=payload.min_price,
    )

    rule = RepricerRule(
        account_id=lot.account_id,
        funpay_lot_id=lot.funpay_lot_id,
        node_id=lot.node_id,
        lot_title=lot.title,
        keyword_filter=payload.keyword_filter.strip(),
        min_price=payload.min_price,
        max_price=payload.max_price,
        step=payload.step,
        min_price_seal=seal,
        only_online=payload.only_online,
        ignore_single_stock=payload.ignore_single_stock,
        max_drop_percent=payload.max_drop_percent,
        sync_stock_group=(payload.sync_stock_group or "").strip() or None,
    )
    db.add(rule)
    await db.commit()
    await db.refresh(rule)
    return {"id": rule.id, "status": "created"}


@router.post("/repricer/run", dependencies=[Depends(require_auth)])
async def run_repricer_now(request: Request) -> dict[str, object]:
    await _ensure_manager_started(request)
    service: SmartRepricerService | None = getattr(request.app.state, "repricer_service", None)
    if service is None:
        raise HTTPException(status_code=400, detail="Сервис репрайсера не запущен.")
    reports = await service.run_cycle()
    return {"reports": reports}


@router.delete("/repricer/{rule_id}", dependencies=[Depends(require_auth)])
async def delete_repricer_rule(
    rule_id: int,
    db: AsyncSession = Depends(get_db),
) -> dict[str, str]:
    rule = await db.get(RepricerRule, rule_id)
    if rule is None:
        raise HTTPException(status_code=404, detail="Правило репрайсера не найдено")
    await db.delete(rule)
    await db.commit()
    return {"status": "deleted"}


class CarouselCreateIn(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    node_id: int = Field(..., gt=0)
    account_ids_csv: str = Field(..., min_length=3, max_length=200)
    interval_minutes: int = Field(default=60, ge=5, le=1440)


@router.post("/stock/sync-funpay", dependencies=[Depends(require_auth)])
async def sync_stock_with_funpay_now(request: Request) -> dict[str, object]:
    """Принудительно синхронизирует остатки всех групп склада с лотами на FunPay (Zero-Refund)."""
    await _ensure_manager_started(request)
    sync_svc: ZeroRefundStockSyncService | None = getattr(request.app.state, "stock_sync_service", None)
    if sync_svc is None:
        raise HTTPException(status_code=400, detail="Сервис синхронизации склада не инициализирован.")
    logs = await sync_svc.sync_stock_to_funpay()
    return {"logs": logs}


@router.get("/customers/{username}/radar", dependencies=[Depends(require_auth)])
async def get_customer_radar(
    username: str,
    db: AsyncSession = Depends(get_db),
) -> dict[str, object]:
    """Кросс-аккаунтный Радар Покупателя: сводка по всем аккаунтам, покупкам, сообщениям и Trust Score."""
    uname_clean = username.strip()
    uname_lower = uname_clean.lower()

    accounts = {
        a.id: (a.label or f"#{a.id}")
        for a in (await db.execute(select(Account))).scalars().all()
    }
    bl_entry = (
        await db.execute(
            select(BlacklistEntry).where(func.lower(BlacklistEntry.username) == uname_lower).limit(1)
        )
    ).scalar_one_or_none()

    deliveries = (
        (
            await db.execute(
                select(StockItem).where(
                    StockItem.is_used.is_(True),
                    func.lower(StockItem.delivered_buyer) == uname_lower,
                )
            )
        )
        .scalars()
        .all()
    )
    messages = (
        (
            await db.execute(
                select(ChatMessage).where(func.lower(ChatMessage.username) == uname_lower)
            )
        )
        .scalars()
        .all()
    )

    unique_orders = {d.delivered_order_id for d in deliveries if d.delivered_order_id}
    touched_account_ids = {m.account_id for m in messages} | {
        d.delivered_account_id for d in deliveries if d.delivered_account_id
    }
    touched_account_labels = [accounts.get(aid, f"#{aid}") for aid in sorted(touched_account_ids) if aid]

    if bl_entry is not None:
        trust_score = 0
        verdict = f"🚫 В ЧЕРНОМ СПИСКЕ ({bl_entry.reason})"
        badge_level = "error"
    elif len(unique_orders) >= 3:
        trust_score = 98
        verdict = "💎 VIP-покупатель (проверен на ваших аккаунтах)"
        badge_level = "active"
    elif len(unique_orders) >= 1:
        trust_score = 85
        verdict = "✓ Надежный покупатель (есть успешные покупки)"
        badge_level = "active"
    elif len(touched_account_labels) > 1:
        trust_score = 60
        verdict = f"👀 Пишет сразу на {len(touched_account_labels)} ваших аккаунта без покупок"
        badge_level = "warn"
    else:
        trust_score = 50
        verdict = "Новый покупатель (покупок пока нет)"
        badge_level = "pending"

    return {
        "username": uname_clean,
        "is_blacklisted": bl_entry is not None,
        "blacklist_reason": bl_entry.reason if bl_entry else None,
        "trust_score": trust_score,
        "verdict": verdict,
        "badge_level": badge_level,
        "orders_count": len(unique_orders),
        "items_delivered": len(deliveries),
        "messages_count": len(messages),
        "accounts_seen": touched_account_labels,
    }


@router.get("/deliveries/{delivery_id}/dossier", dependencies=[Depends(require_auth)])
async def generate_arbitration_dossier(
    delivery_id: int,
    request: Request,
    db: AsyncSession = Depends(get_db),
) -> dict[str, object]:
    """Формирует серверное досье для арбитража FunPay с SHA-256 хэшами товаров и логом чата."""
    crypto = request.app.state.vault.crypto
    target_item = await db.get(StockItem, delivery_id)
    if target_item is None or not target_item.delivered_order_id:
        raise HTTPException(status_code=404, detail="Выдача не найдена")

    order_id = target_item.delivered_order_id
    buyer = target_item.delivered_buyer or "unknown"
    acc_id = target_item.delivered_account_id

    same_order_items = (
        (
            await db.execute(
                select(StockItem)
                .where(StockItem.delivered_order_id == order_id)
                .order_by(StockItem.id.asc())
            )
        )
        .scalars()
        .all()
    )
    buyer_total_items = int(
        (
            await db.execute(
                select(func.count(StockItem.id)).where(
                    StockItem.is_used.is_(True),
                    func.lower(StockItem.delivered_buyer) == buyer.lower(),
                )
            )
        ).scalar()
        or 0
    )

    acc = await db.get(Account, acc_id) if acc_id else None
    acc_title = f"{acc.label} (@{acc.username or '—'}, ID: {acc.funpay_user_id or '—'})" if acc else f"#{acc_id}"

    chat_logs = (
        (
            await db.execute(
                select(ChatMessage)
                .where(func.lower(ChatMessage.username) == buyer.lower())
                .order_by(ChatMessage.id.desc())
                .limit(25)
            )
        )
        .scalars()
        .all()
    )
    chat_logs_chronological = list(reversed(chat_logs))

    items_lines: list[str] = []
    for idx, it in enumerate(same_order_items, 1):
        try:
            raw_val = crypto.decrypt(it.content_enc)
        except Exception:
            raw_val = "[Ошибка расшифровки]"
        sha256_hex = hashlib.sha256(raw_val.encode("utf-8")).hexdigest()[:16]
        items_lines.append(f"  [{idx}] {raw_val} (SHA-256 отпечаток склада: {sha256_hex})")

    transcript_lines: list[str] = []
    for m in chat_logs_chronological:
        ts = m.created_at.isoformat().replace("T", " ")[:19]
        who = "ПРОДАВЕЦ (Автовыдача/Ответ)" if m.is_outgoing else f"ПОКУПАТЕЛЬ ({m.username})"
        if m.text.startswith("[Система]"):
            who = "СИСТЕМА FUNPAY"
        fp_mid = f"msg_id={m.funpay_message_id}" if m.funpay_message_id > 0 else "local"
        transcript_lines.append(f"  [{ts} UTC] [{fp_mid}] {who}: {m.text}")

    delivered_ts = target_item.delivered_at.isoformat() if target_item.delivered_at else "—"
    report_text = "\n".join(
        [
            "==================================================================",
            "⚖️ ОФИЦИАЛЬНОЕ ДОСЬЕ АВТОВЫДАЧИ ДЛЯ АРБИТРАЖА FUNPAY (EVIDENCE PACK)",
            "==================================================================",
            f"Номер заказа FunPay : #{order_id}",
            f"Покупатель          : {buyer}",
            f"Аккаунт продавца    : {acc_title}",
            f"Группа склада       : {target_item.group_name}",
            f"Время выдачи (UTC)  : {delivered_ts}",
            f"Выдано единиц       : {len(same_order_items)} шт.",
            f"Всего покупок у нас : {buyer_total_items} шт. (по всем аккаунтам)",
            "------------------------------------------------------------------",
            "ВЫДАННЫЕ ЦИФРОВЫЕ ТОВАРЫ (С КРИПТО-ОТПЕЧАТКОМ ЦЕЛОСТНОСТИ СКЛАДА):",
            *items_lines,
            "------------------------------------------------------------------",
            "ХРОНОЛОГИЧЕСКАЯ ВЫПИСКА ИЗ ЧАТА С ПОКУПАТЕЛЕМ (С ID СООБЩЕНИЙ FUNPAY):",
            *(transcript_lines or ["  [Лог чата отсутствует]"]),
            "==================================================================",
            "Заключение: Оплата заказа верифицирована по системному уведомлению FunPay.",
            "Товар был атомарно зарезервирован и отправлен в чат покупателю без ошибок.",
        ]
    )

    return {
        "order_id": order_id,
        "buyer": buyer,
        "report_text": report_text,
    }


@router.get("/carousel", dependencies=[Depends(require_auth)])
async def list_carousel_groups(db: AsyncSession = Depends(get_db)) -> list[dict[str, object]]:
    rows = (await db.execute(select(CarouselGroup).order_by(CarouselGroup.id.asc()))).scalars().all()
    return [
        {
            "id": g.id,
            "name": g.name,
            "node_id": g.node_id,
            "account_ids_csv": g.account_ids_csv,
            "interval_minutes": g.interval_minutes,
            "active_account_id": g.active_account_id,
            "last_rotated_at": g.last_rotated_at.isoformat() if g.last_rotated_at else None,
            "last_status": g.last_status,
            "enabled": g.enabled,
        }
        for g in rows
    ]


@router.post("/carousel", dependencies=[Depends(require_auth)])
async def create_carousel_group(
    payload: CarouselCreateIn,
    request: Request,
    db: AsyncSession = Depends(get_db),
) -> dict[str, object]:
    await _ensure_manager_started(request)
    acc_ids = [x.strip() for x in payload.account_ids_csv.split(",") if x.strip().isdigit()]
    if len(acc_ids) < 2:
        raise HTTPException(
            status_code=400,
            detail="Укажите минимум 2 ID аккаунта через запятую (например: 1, 2).",
        )
    group = CarouselGroup(
        name=payload.name.strip(),
        node_id=payload.node_id,
        account_ids_csv=",".join(acc_ids),
        interval_minutes=payload.interval_minutes,
    )
    db.add(group)
    await db.commit()
    await db.refresh(group)
    return {"id": group.id, "status": "created"}


@router.post("/carousel/{group_id}/rotate", dependencies=[Depends(require_auth)])
async def rotate_carousel_now(group_id: int, request: Request) -> dict[str, object]:
    await _ensure_manager_started(request)
    svc: SmartCarouselService | None = getattr(request.app.state, "carousel_service", None)
    if svc is None:
        raise HTTPException(status_code=400, detail="Сервис карусели не запущен.")
    try:
        return await svc.rotate_group(group_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.delete("/carousel/{group_id}", dependencies=[Depends(require_auth)])
async def delete_carousel_group(group_id: int, db: AsyncSession = Depends(get_db)) -> dict[str, str]:
    group = await db.get(CarouselGroup, group_id)
    if group is None:
        raise HTTPException(status_code=404, detail="Группа карусели не найдена")
    await db.delete(group)
    await db.commit()
    return {"status": "deleted"}


class EncryptedBackupIn(BaseModel):
    encrypted_blob: str = Field(..., min_length=20)


@router.get("/accounting/summary", dependencies=[Depends(require_auth)])
async def get_accounting_summary(db: AsyncSession = Depends(get_db)) -> dict[str, object]:
    """Считает общую выручку, себестоимость (COGS), чистую прибыль, ROI и капитал в остатках склада."""
    items = (await db.execute(select(StockItem))).scalars().all()

    sold_revenue = Decimal("0.00")
    sold_cost = Decimal("0.00")
    stock_cost_value = Decimal("0.00")
    stock_retail_value = Decimal("0.00")

    for it in items:
        c_price = Decimal(str(it.cost_price or "0.00"))
        s_price = Decimal(str(it.sell_price or "0.00"))
        if it.is_used:
            sold_revenue += s_price
            sold_cost += c_price
        else:
            stock_cost_value += c_price
            stock_retail_value += s_price

    net_profit = sold_revenue - sold_cost
    potential_profit = stock_retail_value - stock_cost_value
    roi_percent = (
        float((net_profit / sold_cost) * Decimal("100.0"))
        if sold_cost > Decimal("0.00")
        else 0.0
    )

    return {
        "sold_revenue": str(sold_revenue.quantize(Decimal("0.01"))),
        "sold_cost": str(sold_cost.quantize(Decimal("0.01"))),
        "net_profit": str(net_profit.quantize(Decimal("0.01"))),
        "roi_percent": round(roi_percent, 1),
        "stock_cost_value": str(stock_cost_value.quantize(Decimal("0.01"))),
        "stock_retail_value": str(stock_retail_value.quantize(Decimal("0.01"))),
        "potential_profit": str(potential_profit.quantize(Decimal("0.01"))),
    }


@router.get("/backup/export", dependencies=[Depends(require_auth)])
async def export_encrypted_backup(
    request: Request,
    db: AsyncSession = Depends(get_db),
) -> dict[str, object]:
    """Экспортирует все правила, ЧС, карусели и свободный склад в единый зашифрованный контейнер (.fpnexus)."""
    crypto = request.app.state.vault.crypto

    delivery_rules = (await db.execute(select(AutoDeliveryRule))).scalars().all()
    reply_rules = (await db.execute(select(AutoReplyRule))).scalars().all()
    blacklist = (await db.execute(select(BlacklistEntry))).scalars().all()
    carousels = (await db.execute(select(CarouselGroup))).scalars().all()
    unused_stock = (
        (await db.execute(select(StockItem).where(StockItem.is_used.is_(False))))
        .scalars()
        .all()
    )

    stock_dump: list[dict[str, str]] = []
    for st in unused_stock:
        try:
            plain = crypto.decrypt(st.content_enc)
        except Exception:
            continue
        stock_dump.append(
            {
                "group_name": st.group_name,
                "content": plain,
                "cost_price": str(st.cost_price or "0.00"),
                "sell_price": str(st.sell_price or "0.00"),
            }
        )

    payload = {
        "app": "FunPay Nexus",
        "version": "0.6.0",
        "exported_at": datetime.now(timezone.utc).isoformat(),
        "delivery_rules": [
            {
                "name": r.name,
                "match_keyword": r.match_keyword,
                "stock_group": r.stock_group,
                "message_template": r.message_template,
                "enabled": r.enabled,
            }
            for r in delivery_rules
        ],
        "auto_replies": [
            {
                "trigger_word": r.trigger_word,
                "match_mode": r.match_mode,
                "reply_text": r.reply_text,
                "enabled": r.enabled,
            }
            for r in reply_rules
        ],
        "blacklist": [
            {"username": b.username, "reason": b.reason}
            for b in blacklist
        ],
        "carousels": [
            {
                "name": c.name,
                "node_id": c.node_id,
                "account_ids_csv": c.account_ids_csv,
                "interval_minutes": c.interval_minutes,
            }
            for c in carousels
        ],
        "unused_stock": stock_dump,
    }

    raw_json = json.dumps(payload, ensure_ascii=False)
    encrypted_blob = crypto.encrypt(raw_json)
    return {
        "filename": f"funpay_nexus_backup_{datetime.now(timezone.utc).strftime('%Y-%m-%d')}.fpnexus",
        "encrypted_blob": encrypted_blob,
        "stats": {
            "rules": len(delivery_rules),
            "auto_replies": len(reply_rules),
            "blacklist": len(blacklist),
            "stock_items": len(stock_dump),
        },
    }


@router.post("/backup/import", dependencies=[Depends(require_auth)])
async def import_encrypted_backup(
    payload: EncryptedBackupIn,
    request: Request,
    db: AsyncSession = Depends(get_db),
) -> dict[str, object]:
    """Расшифровывает контейнер .fpnexus текущим мастер-ключом и восстанавливает данные без дубликатов."""
    crypto = request.app.state.vault.crypto
    try:
        raw_json = crypto.decrypt(payload.encrypted_blob.strip())
        data = json.loads(raw_json)
    except Exception as exc:
        raise HTTPException(
            status_code=400,
            detail="Не удалось расшифровать бэкап: файл поврежден или создан с другим мастер-паролем.",
        ) from exc

    if not isinstance(data, dict) or data.get("app") != "FunPay Nexus":
        raise HTTPException(status_code=400, detail="Некорректный формат файла бэкапа.")

    restored_rules = 0
    existing_rules = {
        (r.name.lower(), r.match_keyword.lower())
        for r in (await db.execute(select(AutoDeliveryRule))).scalars().all()
    }
    for r in data.get("delivery_rules", []):
        key = (str(r.get("name", "")).lower(), str(r.get("match_keyword", "")).lower())
        if key not in existing_rules and key[0] and key[1]:
            db.add(
                AutoDeliveryRule(
                    name=r["name"],
                    match_keyword=r["match_keyword"],
                    stock_group=r["stock_group"],
                    message_template=r.get("message_template", "Спасибо за покупку!\n{item}"),
                    enabled=bool(r.get("enabled", True)),
                )
            )
            existing_rules.add(key)
            restored_rules += 1

    restored_replies = 0
    existing_replies = {
        r.trigger_word.lower()
        for r in (await db.execute(select(AutoReplyRule))).scalars().all()
    }
    for ar in data.get("auto_replies", []):
        trig = str(ar.get("trigger_word", "")).strip()
        if trig and trig.lower() not in existing_replies:
            db.add(
                AutoReplyRule(
                    trigger_word=trig,
                    match_mode=ar.get("match_mode", "contains"),
                    reply_text=ar.get("reply_text", ""),
                    enabled=bool(ar.get("enabled", True)),
                )
            )
            existing_replies.add(trig.lower())
            restored_replies += 1

    restored_bl = 0
    existing_bl = {
        b.username.lower()
        for b in (await db.execute(select(BlacklistEntry))).scalars().all()
    }
    for b in data.get("blacklist", []):
        uname = str(b.get("username", "")).strip()
        if uname and uname.lower() not in existing_bl:
            db.add(BlacklistEntry(username=uname, reason=b.get("reason", "Восстановлен из бэкапа")))
            existing_bl.add(uname.lower())
            restored_bl += 1

    restored_stock = 0
    for st in data.get("unused_stock", []):
        grp = str(st.get("group_name", "")).strip()
        content = str(st.get("content", "")).strip()
        if not grp or not content:
            continue
        db.add(
            StockItem(
                group_name=grp,
                content_enc=crypto.encrypt(content),
                cost_price=Decimal(str(st.get("cost_price", "0.00"))),
                sell_price=Decimal(str(st.get("sell_price", "0.00"))),
            )
        )
        restored_stock += 1

    await db.commit()
    return {
        "status": "restored",
        "restored_rules": restored_rules,
        "restored_replies": restored_replies,
        "restored_blacklist": restored_bl,
        "restored_stock": restored_stock,
    }
