"""WebSocket Hub для передачи живых логов и событий в браузер."""

from __future__ import annotations

import asyncio
from typing import Any

from fastapi import WebSocket


class WebSocketHub:
    """Хранит активные WebSocket-подключения и рассылает JSON-события."""

    def __init__(self) -> None:
        self._connections: set[WebSocket] = set()
        self._loop: asyncio.AbstractEventLoop | None = None

    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self._connections.add(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        self._connections.discard(websocket)

    async def close_all(self, code: int = 1008) -> None:
        """Принудительно закрывает все активные WebSocket-сессии (например, при блокировке Vault)."""
        for ws in list(self._connections):
            try:
                await ws.close(code=code)
            except Exception:
                pass
        self._connections.clear()

    async def broadcast(self, message: dict[str, Any]) -> None:
        if not self._connections:
            return
        dead: list[WebSocket] = []
        for ws in list(self._connections):
            try:
                await ws.send_json(message)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self._connections.discard(ws)

    def broadcast_threadsafe(self, message: dict[str, Any]) -> None:
        """Безопасная отправка из синхронных обработчиков (например, logging.Handler)."""
        if self._loop is None or not self._connections:
            return
        if self._loop.is_running():
            self._loop.call_soon_threadsafe(
                asyncio.create_task,
                self.broadcast(message),
            )
