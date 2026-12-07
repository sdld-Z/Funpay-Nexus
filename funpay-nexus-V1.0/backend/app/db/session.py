"""Асинхронное подключение к БД (SQLite WAL по умолчанию, совместимость с PostgreSQL)."""

from __future__ import annotations

from collections.abc import AsyncIterator

from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import DATA_DIR, settings
from app.db.models import Base

DATA_DIR.mkdir(parents=True, exist_ok=True)

engine = create_async_engine(
    settings.database_url,
    echo=False,
    future=True,
)

if settings.database_url.startswith("sqlite"):
    @event.listens_for(engine.sync_engine, "connect")
    def _set_sqlite_pragma(dbapi_connection: object, _: object) -> None:
        cursor = dbapi_connection.cursor()  # type: ignore[attr-defined]
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

async_session_factory = async_sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


async def init_db() -> None:
    """Создает таблицы и мягко добавляет новые колонки при обновлении версии."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        # Безопасная миграция новых колонок в stock_items для уже созданных БД
        for col_sql in (
            "ALTER TABLE stock_items ADD COLUMN delivered_buyer VARCHAR(120)",
            "ALTER TABLE stock_items ADD COLUMN delivered_account_id INTEGER",
            "ALTER TABLE stock_items ADD COLUMN cost_price NUMERIC(12, 2) DEFAULT 0.00",
            "ALTER TABLE stock_items ADD COLUMN sell_price NUMERIC(12, 2) DEFAULT 0.00",
        ):
            try:
                await conn.execute(text(col_sql))
            except Exception:
                pass


async def get_db() -> AsyncIterator[AsyncSession]:
    """DI-генератор сессий для FastAPI."""
    async with async_session_factory() as session:
        yield session
