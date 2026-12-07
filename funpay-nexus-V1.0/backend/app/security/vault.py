"""Хранилище мастер-ключа в оперативной памяти (RAM) и управление сессиями."""

from __future__ import annotations

import base64
import json
import os
import secrets
import time
from pathlib import Path

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.kdf.pbkdf2 import PBKDF2HMAC

from app.security.crypto import CryptoManager

_CANARY_TEXT = "FUNPAY_NEXUS_VAULT_OK"
_PBKDF2_ITERATIONS = 600_000
_MAX_FAILED_ATTEMPTS = 5
_LOCKOUT_SECONDS = 60.0


def _derive_fernet_key(password: str, salt: bytes) -> str:
    """Вычисляет 32-байтный ключ Fernet из мастер-пароля (только в RAM)."""
    kdf = PBKDF2HMAC(
        algorithm=hashes.SHA256(),
        length=32,
        salt=salt,
        iterations=_PBKDF2_ITERATIONS,
    )
    return base64.urlsafe_b64encode(kdf.derive(password.encode("utf-8"))).decode("ascii")


class VaultManager:
    """Управляет разблокировкой шифрования мастер-паролем и токенами сессий."""

    def __init__(self, vault_file: Path) -> None:
        self._vault_file = vault_file
        self._crypto: CryptoManager | None = None
        self._sessions: set[str] = set()
        self._failed_attempts: int = 0
        self._lockout_until: float = 0.0

    @property
    def is_initialized(self) -> bool:
        return self._vault_file.exists()

    @property
    def is_unlocked(self) -> bool:
        return self._crypto is not None

    @property
    def crypto(self) -> CryptoManager:
        if self._crypto is None:
            raise RuntimeError("Хранилище заблокировано.")
        return self._crypto

    def setup(self, password: str) -> str:
        """Создает новое хранилище с мастер-паролем и возвращает токен сессии."""
        if self.is_initialized:
            raise ValueError("Хранилище уже инициализировано.")
        if len(password) < 8:
            raise ValueError("Мастер-пароль должен быть не короче 8 символов.")

        salt = os.urandom(16)
        key = _derive_fernet_key(password, salt)
        crypto = CryptoManager(key)
        canary = crypto.encrypt(_CANARY_TEXT)

        self._vault_file.parent.mkdir(parents=True, exist_ok=True)
        self._vault_file.write_text(
            json.dumps(
                {
                    "salt": base64.b64encode(salt).decode("ascii"),
                    "canary": canary,
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        if os.name == "posix":
            os.chmod(self._vault_file, 0o600)

        self._crypto = crypto
        self._failed_attempts = 0
        self._lockout_until = 0.0
        return self.create_session()

    def unlock(self, password: str) -> str:
        """Проверяет мастер-пароль с защитой от брутфорса и загружает ключ в RAM."""
        if not self.is_initialized:
            raise ValueError("Хранилище не создано. Сначала задайте мастер-пароль.")

        now = time.monotonic()
        if now < self._lockout_until:
            wait = int(self._lockout_until - now) + 1
            raise ValueError(f"Слишком много попыток. Повторите через {wait} сек.")

        data = json.loads(self._vault_file.read_text(encoding="utf-8"))
        salt = base64.b64decode(data["salt"])
        key = _derive_fernet_key(password, salt)
        crypto = CryptoManager(key)

        try:
            decrypted = crypto.decrypt(data["canary"])
        except ValueError as exc:
            self._register_failure()
            raise ValueError("Неверный мастер-пароль.") from exc

        if decrypted != _CANARY_TEXT:
            self._register_failure()
            raise ValueError("Неверный мастер-пароль.")

        self._failed_attempts = 0
        self._lockout_until = 0.0
        self._crypto = crypto
        return self.create_session()

    def _register_failure(self) -> None:
        self._failed_attempts += 1
        if self._failed_attempts >= _MAX_FAILED_ATTEMPTS:
            self._lockout_until = time.monotonic() + _LOCKOUT_SECONDS
            self._failed_attempts = 0

    def lock(self) -> None:
        """Стирает ключ из оперативной памяти и сбрасывает все сессии."""
        self._crypto = None
        self._sessions.clear()

    def create_session(self) -> str:
        token = secrets.token_urlsafe(32)
        self._sessions.add(token)
        return token

    def verify_session(self, token: str | None) -> bool:
        return self.is_unlocked and bool(token) and token in self._sessions

    def verify_password(self, password: str) -> bool:
        """Проверяет мастер-пароль для критических операций (изменение min_price)."""
        if not self.is_initialized or not self.is_unlocked:
            return False
        try:
            data = json.loads(self._vault_file.read_text(encoding="utf-8"))
            salt = base64.b64decode(data["salt"])
            key = _derive_fernet_key(password, salt)
            test_crypto = CryptoManager(key)
            return test_crypto.decrypt(data["canary"]) == _CANARY_TEXT
        except Exception:
            return False
