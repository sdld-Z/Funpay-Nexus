"""Точка входа FastAPI приложения FunPay Nexus."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from urllib.parse import urlparse

from fastapi import FastAPI, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

from app.api.routes import router as api_v1_router
from app.api.ws import WebSocketHub
from app.config import DATA_DIR, PROJECT_ROOT, VAULT_FILE, settings
from app.core.events import Event, EventBus
from app.db.session import init_db
from app.security.logging import live_log_handler, setup_logging
from app.security.vault import VaultManager

FRONTEND_DIR = PROJECT_ROOT / "frontend_static"
FRONTEND_INDEX = FRONTEND_DIR / "index.html"
FRONTEND_CSS = FRONTEND_DIR / "styles.css"


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Инициализирует БД, Vault (в заблокированном виде), Event Bus и WebSocket."""
    setup_logging(settings.log_level)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    await init_db()

    vault = VaultManager(VAULT_FILE)
    event_bus = EventBus()
    ws_hub = WebSocketHub()
    ws_hub.bind_loop(asyncio.get_running_loop())

    live_log_handler.set_listener(
        lambda entry: ws_hub.broadcast_threadsafe({"kind": "log", "data": entry})
    )

    async def _forward_event(event: Event) -> None:
        await ws_hub.broadcast(
            {
                "kind": "event",
                "data": {
                    "type": str(event.type),
                    "account_id": event.account_id,
                    "payload": event.payload,
                    "timestamp": event.timestamp.isoformat(),
                },
            }
        )

    event_bus.subscribe("*", _forward_event, priority=-10)

    app.state.vault = vault
    app.state.event_bus = event_bus
    app.state.ws_hub = ws_hub
    app.state.account_manager = None
    app.state.inbox_service = None
    app.state.telegram_bridge = None

    try:
        yield
    finally:
        live_log_handler.set_listener(None)
        if app.state.telegram_bridge is not None:
            await app.state.telegram_bridge.stop()
        if app.state.inbox_service is not None:
            app.state.inbox_service.stop()
        if app.state.account_manager is not None:
            await app.state.account_manager.stop()
        await ws_hub.close_all()
        vault.lock()


app = FastAPI(
    title="FunPay Nexus",
    version="1.0.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def security_headers_and_csrf_middleware(request: Request, call_next):
    host_header = (request.headers.get("host") or "").split(":")[0].lower()
    allowed_hosts = {"127.0.0.1", "localhost", settings.host.lower()}
    if host_header and host_header not in allowed_hosts and settings.host == "127.0.0.1":
        return Response("Forbidden Host", status_code=403)

    if request.method in {"POST", "PUT", "DELETE", "PATCH"}:
        origin = request.headers.get("origin")
        host = request.headers.get("host")
        if origin and host and urlparse(origin).netloc != host:
            return Response("CSRF Origin Mismatch", status_code=403)

    response: Response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    return response


app.include_router(api_v1_router)


@app.get("/", include_in_schema=False)
async def serve_dashboard() -> FileResponse:
    return FileResponse(FRONTEND_INDEX, headers={"Cache-Control": "no-store"})


@app.get("/styles.css", include_in_schema=False)
async def serve_styles() -> FileResponse:
    return FileResponse(
        FRONTEND_CSS,
        media_type="text/css",
        headers={"Cache-Control": "no-store"},
    )


@app.websocket("/ws/events")
async def websocket_events(websocket: WebSocket) -> None:
    origin = websocket.headers.get("origin")
    host = websocket.headers.get("host")
    if not origin or not host or urlparse(origin).netloc != host:
        await websocket.close(code=1008)
        return

    vault: VaultManager = websocket.app.state.vault
    session_token = websocket.cookies.get("nexus_session")
    if not vault.verify_session(session_token):
        await websocket.close(code=1008)
        return

    hub: WebSocketHub = websocket.app.state.ws_hub
    await hub.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        hub.disconnect(websocket)
