"""Модели базы данных SQLAlchemy 2.0 для FunPay Nexus."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    """Базовый класс моделей."""


class Account(Base):
    """Учетная запись FunPay с зашифрованным golden_key и настройками прокси."""

    __tablename__ = "accounts"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    label: Mapped[str] = mapped_column(String(120), nullable=False)
    funpay_user_id: Mapped[int | None] = mapped_column(Integer, unique=True, nullable=True)
    username: Mapped[str | None] = mapped_column(String(120), nullable=True)
    golden_key_enc: Mapped[str] = mapped_column(Text, nullable=False)
    proxy_url_enc: Mapped[str | None] = mapped_column(Text, nullable=True)
    impersonate_profile: Mapped[str] = mapped_column(String(40), default="chrome124")
    rate_limit_rps: Mapped[float] = mapped_column(Numeric(5, 2), default=Decimal("1.50"))
    status: Mapped[str] = mapped_column(String(32), default="pending")
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    balance: Mapped[Decimal] = mapped_column(Numeric(12, 2), default=Decimal("0.00"))
    currency: Mapped[str] = mapped_column(String(8), default="RUB")
    auto_raise_enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    last_sync_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow)

    lots: Mapped[list[Lot]] = relationship(
        back_populates="account",
        cascade="all, delete-orphan",
    )
    raise_states: Mapped[list[RaiseState]] = relationship(
        back_populates="account",
        cascade="all, delete-orphan",
    )


class Lot(Base):
    """Кэш лотов продавца на FunPay."""

    __tablename__ = "lots"
    __table_args__ = (
        UniqueConstraint("account_id", "funpay_lot_id", name="uq_account_lot"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    account_id: Mapped[int] = mapped_column(ForeignKey("accounts.id", ondelete="CASCADE"))
    funpay_lot_id: Mapped[int] = mapped_column(Integer, nullable=False)
    game_id: Mapped[int] = mapped_column(Integer, default=0)
    node_id: Mapped[int] = mapped_column(Integer, default=0)
    category_name: Mapped[str] = mapped_column(String(200), default="")
    title: Mapped[str] = mapped_column(String(300), nullable=False)
    price: Mapped[Decimal] = mapped_column(Numeric(12, 2), default=Decimal("0.00"))
    currency: Mapped[str] = mapped_column(String(8), default="RUB")
    amount: Mapped[int | None] = mapped_column(Integer, nullable=True)
    synced_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow)

    account: Mapped[Account] = relationship(back_populates="lots")


class RaiseState(Base):
    """Состояние кулдауна автоподнятия по категории аккаунта."""

    __tablename__ = "raise_states"
    __table_args__ = (
        UniqueConstraint("account_id", "node_id", name="uq_account_raise_node"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    account_id: Mapped[int] = mapped_column(ForeignKey("accounts.id", ondelete="CASCADE"))
    game_id: Mapped[int] = mapped_column(Integer, nullable=False)
    node_id: Mapped[int] = mapped_column(Integer, nullable=False)
    category_name: Mapped[str] = mapped_column(String(200), default="")
    next_raise_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_raised_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    account: Mapped[Account] = relationship(back_populates="raise_states")


class ChatMessage(Base):
    """Кэш сообщений для Единого инбокса."""

    __tablename__ = "chat_messages"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    account_id: Mapped[int] = mapped_column(ForeignKey("accounts.id", ondelete="CASCADE"))
    chat_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    username: Mapped[str] = mapped_column(String(120), nullable=False)
    funpay_message_id: Mapped[int] = mapped_column(Integer, default=0)
    is_outgoing: Mapped[bool] = mapped_column(Boolean, default=False)
    text: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow)


class StockItem(Base):
    """Общий склад цифровых товаров (ключи, аккаунты, строки) для автовыдачи."""

    __tablename__ = "stock_items"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    group_name: Mapped[str] = mapped_column(String(120), nullable=False, index=True)
    content_enc: Mapped[str] = mapped_column(Text, nullable=False)
    cost_price: Mapped[Decimal] = mapped_column(Numeric(12, 2), default=Decimal("0.00"))
    sell_price: Mapped[Decimal] = mapped_column(Numeric(12, 2), default=Decimal("0.00"))
    is_used: Mapped[bool] = mapped_column(Boolean, default=False, index=True)
    delivered_order_id: Mapped[str | None] = mapped_column(String(32), nullable=True, index=True)
    delivered_buyer: Mapped[str | None] = mapped_column(String(120), nullable=True)
    delivered_account_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow)


class AutoDeliveryRule(Base):
    """Правило автовыдачи: ключевое слово в заказе -> группа склада и шаблон ответа."""

    __tablename__ = "auto_delivery_rules"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    match_keyword: Mapped[str] = mapped_column(String(200), nullable=False)
    stock_group: Mapped[str] = mapped_column(String(120), nullable=False)
    message_template: Mapped[str] = mapped_column(
        Text,
        default="Спасибо за покупку! Ваш товар:\n{item}",
    )
    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow)


class AutoReplyRule(Base):
    """Правило автоответчика (FAQ-триггер) для входящих сообщений в чате."""

    __tablename__ = "auto_reply_rules"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    trigger_word: Mapped[str] = mapped_column(String(200), nullable=False)
    match_mode: Mapped[str] = mapped_column(String(32), default="contains")
    reply_text: Mapped[str] = mapped_column(Text, nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow)


class BlacklistEntry(Base):
    """Глобальный черный список покупателей (блокирует автовыдачу и автоответчик)."""

    __tablename__ = "blacklist_entries"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    username: Mapped[str] = mapped_column(String(120), unique=True, nullable=False, index=True)
    reason: Mapped[str] = mapped_column(String(300), default="Добавлен вручную")
    block_auto_delivery: Mapped[bool] = mapped_column(Boolean, default=True)
    block_auto_reply: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow)


class TelegramConfig(Base):
    """Настройки Telegram-моста (токен бота зашифрован ключом Vault)."""

    __tablename__ = "telegram_config"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    bot_token_enc: Mapped[str] = mapped_column(Text, nullable=False)
    admin_chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    notify_messages: Mapped[bool] = mapped_column(Boolean, default=True)
    notify_orders: Mapped[bool] = mapped_column(Boolean, default=True)
    notify_alerts: Mapped[bool] = mapped_column(Boolean, default=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow)


class RepricerRule(Base):
    """Правило крипто-защищенного Умного Репрайсера (HMAC min_price_seal) и авто-синхронизации склада."""

    __tablename__ = "repricer_rules"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    account_id: Mapped[int] = mapped_column(ForeignKey("accounts.id", ondelete="CASCADE"))
    funpay_lot_id: Mapped[int] = mapped_column(Integer, nullable=False)
    node_id: Mapped[int] = mapped_column(Integer, nullable=False)
    lot_title: Mapped[str] = mapped_column(String(300), default="")
    keyword_filter: Mapped[str] = mapped_column(String(200), default="")
    min_price: Mapped[Decimal] = mapped_column(Numeric(12, 2), nullable=False)
    max_price: Mapped[Decimal] = mapped_column(Numeric(12, 2), nullable=False)
    step: Mapped[Decimal] = mapped_column(Numeric(8, 2), default=Decimal("0.01"))
    min_price_seal: Mapped[str] = mapped_column(Text, nullable=False)
    only_online: Mapped[bool] = mapped_column(Boolean, default=True)
    ignore_single_stock: Mapped[bool] = mapped_column(Boolean, default=True)
    max_drop_percent: Mapped[int] = mapped_column(Integer, default=40)
    sync_stock_group: Mapped[str | None] = mapped_column(String(120), nullable=True)
    last_price: Mapped[Decimal | None] = mapped_column(Numeric(12, 2), nullable=True)
    last_status: Mapped[str] = mapped_column(String(200), default="Ожидание первого цикла")
    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow)


class CarouselGroup(Base):
    """Группа Умной Карусели аккаунтов для поочередной торговли в категории без бана за твинки."""

    __tablename__ = "carousel_groups"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    node_id: Mapped[int] = mapped_column(Integer, nullable=False)
    account_ids_csv: Mapped[str] = mapped_column(String(200), nullable=False)
    interval_minutes: Mapped[int] = mapped_column(Integer, default=60)
    active_account_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    last_rotated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_status: Mapped[str] = mapped_column(String(250), default="Ожидание запуска смены")
    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utcnow)
