"""Конфигурация приложения FunPay Nexus."""

from __future__ import annotations

from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"
ENV_FILE = PROJECT_ROOT / ".env"
VAULT_FILE = DATA_DIR / "vault.json"


class Settings(BaseSettings):
    """Основные настройки FunPay Nexus."""

    model_config = SettingsConfigDict(
        env_file=str(ENV_FILE),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = "sqlite+aiosqlite:///./data/funpay_nexus.db"
    host: str = "127.0.0.1"
    port: int = 8000
    log_level: str = "INFO"


settings = Settings()