"""Шифрование чувствительных данных (golden_key, учетные данные прокси) через Fernet."""

from __future__ import annotations

from cryptography.fernet import Fernet, InvalidToken


class CryptoManager:
    """Обертка над Fernet (AES-128-CBC + HMAC-SHA256) для защиты секретов в БД."""

    def __init__(self, key: str) -> None:
        self._fernet = Fernet(key.encode("ascii"))

    def encrypt(self, plaintext: str) -> str:
        """Шифрует строку и возвращает base64-токен."""
        return self._fernet.encrypt(plaintext.encode("utf-8")).decode("ascii")

    def decrypt(self, token: str) -> str:
        """Расшифровывает токен. При поврежденном ключе выбрасывает ValueError."""
        try:
            return self._fernet.decrypt(token.encode("ascii")).decode("utf-8")
        except InvalidToken as exc:
            raise ValueError(
                "Не удалось расшифровать данные: неверный ENCRYPTION_KEY или поврежден токен."
            ) from exc
