"""Сервисы Zero-Refund синхронизации остатков склада и Умной Карусели мультиаккаунтов."""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING

from sqlalchemy import func, select

from app.core.events import Event, EventBus, EventType
from app.core.exceptions import FunPayError, RaiseCooldownError
from app.core.parsers.repricer import parse_offer_edit_form
from app.db.models import (
    Account,
    AutoDeliveryRule,
    CarouselGroup,
    Lot,
    RepricerRule,
    StockItem,
)
from app.db.session import async_session_factory

if TYPE_CHECKING:
    from app.services.account_manager import AccountManager

logger = logging.getLogger(__name__)


async def set_funpay_lot_stock_and_active(
    client,
    node_id: int,
    funpay_lot_id: int,
    *,
    active: bool,
    amount: int | None = None,
) -> bool:
    """Обновляет количество (amount) и статус активности (active) лота на FunPay через /lots/offerSave."""
    edit_resp = await client.request(
        "GET",
        f"/lots/offerEdit?node={node_id}&offer={funpay_lot_id}",
    )
    form_data = parse_offer_edit_form(edit_resp.text)
    if not form_data:
        return False

    if client.csrf_token:
        form_data["csrf_token"] = client.csrf_token

    if amount is not None:
        form_data["amount"] = str(max(0, amount))

    if active:
        form_data["active"] = "on"
    else:
        form_data.pop("active", None)

    await client.request(
        "POST",
        "/lots/offerSave",
        ajax=True,
        data=form_data,
        headers={
            "Referer": f"{client.BASE_URL}/lots/offerEdit?node={node_id}&offer={funpay_lot_id}"
        },
    )
    return True


class ZeroRefundStockSyncService:
    """Автоматически синхронизирует остатки склада с лотами FunPay и выключает лоты при остатке 0."""

    def __init__(self, event_bus: EventBus, account_manager: AccountManager) -> None:
        self.event_bus = event_bus
        self.account_manager = account_manager
        self._sync_lock = asyncio.Lock()
        self._unsubs = [
            event_bus.subscribe(EventType.ITEM_DELIVERED, self._on_stock_changed),
            event_bus.subscribe(EventType.LOW_STOCK_ALERT, self._on_stock_changed),
        ]

    def stop(self) -> None:
        for unsub in self._unsubs:
            unsub()
        self._unsubs.clear()

    async def _on_stock_changed(self, event: Event) -> None:
        group = str(event.payload.get("stock_group") or "").strip()
        if group:
            asyncio.create_task(self.sync_stock_to_funpay(target_group=group))

    async def sync_stock_to_funpay(self, target_group: str | None = None) -> list[str]:
        """Синхронизирует количество свободных товаров на складе с привязанными лотами на FunPay."""
        logs: list[str] = []
        async with self._sync_lock:
            async with async_session_factory() as db:
                rules = (
                    (
                        await db.execute(
                            select(AutoDeliveryRule).where(AutoDeliveryRule.enabled.is_(True))
                        )
                    )
                    .scalars()
                    .all()
                )
                repricer_rules = (await db.execute(select(RepricerRule))).scalars().all()
                lots = (await db.execute(select(Lot))).scalars().all()
                accounts = {
                    a.id: a
                    for a in (await db.execute(select(Account))).scalars().all()
                    if a.status == "active"
                }

                # Сопоставляем (account_id, funpay_lot_id) -> stock_group
                lot_to_group: dict[tuple[int, int], tuple[Lot, str]] = {}
                for l in lots:
                    if l.account_id not in accounts:
                        continue
                    for r in rules:
                        if target_group and r.stock_group != target_group:
                            continue
                        if r.match_keyword.lower() in l.title.lower():
                            lot_to_group[(l.account_id, l.funpay_lot_id)] = (l, r.stock_group)
                            break

                for rr in repricer_rules:
                    if not rr.sync_stock_group:
                        continue
                    if target_group and rr.sync_stock_group != target_group:
                        continue
                    matched_lot = next(
                        (
                            l
                            for l in lots
                            if l.account_id == rr.account_id and l.funpay_lot_id == rr.funpay_lot_id
                        ),
                        None,
                    )
                    if matched_lot and matched_lot.account_id in accounts:
                        lot_to_group[(matched_lot.account_id, matched_lot.funpay_lot_id)] = (
                            matched_lot,
                            rr.sync_stock_group,
                        )

                if not lot_to_group:
                    return ["Нет привязанных лотов для синхронизации со складом."]

                # Считаем доступный остаток для нужных групп склада
                groups_needed = {grp for _, grp in lot_to_group.values()}
                group_counts: dict[str, int] = {}
                for grp in groups_needed:
                    cnt = int(
                        (
                            await db.execute(
                                select(func.count(StockItem.id)).where(
                                    StockItem.group_name == grp,
                                    StockItem.is_used.is_(False),
                                )
                            )
                        ).scalar()
                        or 0
                    )
                    group_counts[grp] = cnt

                for (acc_id, fp_lot_id), (lot_obj, grp_name) in lot_to_group.items():
                    acc = accounts.get(acc_id)
                    if acc is None:
                        continue
                    avail = group_counts.get(grp_name, 0)
                    should_be_active = avail > 0
                    try:
                        client = await self.account_manager._get_or_create_client(acc)
                        if client.user_id is None:
                            await client.start()

                        ok = await set_funpay_lot_stock_and_active(
                            client,
                            node_id=lot_obj.node_id,
                            funpay_lot_id=fp_lot_id,
                            active=should_be_active,
                            amount=avail,
                        )
                        if ok:
                            lot_obj.amount = avail
                            state_str = (
                                f"АКТИВЕН ({avail} шт.)"
                                if should_be_active
                                else "ДЕАКТИВИРОВАН (0 шт. — Zero-Refund)"
                            )
                            msg = f"Zero-Refund [{acc.label}] Лот #{fp_lot_id} ({grp_name}): {state_str}"
                            logger.info(msg)
                            logs.append(msg)
                    except Exception as exc:
                        logger.warning("Ошибка Zero-Refund синхронизации лота #%s: %s", fp_lot_id, exc)

                await db.commit()
        return logs


class SmartCarouselService:
    """Умная Карусель аккаунтов: поочередная торговля в одной категории (Anti-Twin Ban + Вечный Топ-1)."""

    def __init__(self, account_manager: AccountManager) -> None:
        self.account_manager = account_manager
        self._task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        self._stop_event.clear()
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._loop())
        logger.info("SmartCarouselService запущен.")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                now = datetime.now(timezone.utc)
                async with async_session_factory() as db:
                    groups = (
                        (
                            await db.execute(
                                select(CarouselGroup).where(CarouselGroup.enabled.is_(True))
                            )
                        )
                        .scalars()
                        .all()
                    )
                for g in groups:
                    last_rot = g.last_rotated_at
                    if last_rot is not None and last_rot.tzinfo is None:
                        last_rot = last_rot.replace(tzinfo=timezone.utc)
                    if last_rot is None or (now - last_rot) >= timedelta(minutes=max(5, g.interval_minutes)):
                        await self.rotate_group(g.id)
            except Exception:
                logger.exception("Ошибка в цикле SmartCarouselService")

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=60.0)
            except TimeoutError:
                pass

    async def rotate_group(self, group_id: int) -> dict[str, object]:
        """Переключает активный аккаунт в группе карусели: ставит остальные на паузу, включает и поднимает текущий."""
        async with self._lock:
            async with async_session_factory() as db:
                group = await db.get(CarouselGroup, group_id)
                if group is None:
                    raise ValueError("Группа карусели не найдена.")

                acc_ids = [
                    int(x.strip())
                    for x in group.account_ids_csv.split(",")
                    if x.strip().isdigit()
                ]
                if len(acc_ids) < 2:
                    raise ValueError("Для карусели нужно указать минимум 2 ID аккаунта через запятую.")

                if group.active_account_id in acc_ids:
                    idx = acc_ids.index(group.active_account_id)
                    next_acc_id = acc_ids[(idx + 1) % len(acc_ids)]
                else:
                    next_acc_id = acc_ids[0]

                accounts = {
                    a.id: a
                    for a in (
                        await db.execute(select(Account).where(Account.id.in_(acc_ids)))
                    )
                    .scalars()
                    .all()
                }
                lots = (
                    (
                        await db.execute(
                            select(Lot).where(
                                Lot.account_id.in_(acc_ids),
                                Lot.node_id == group.node_id,
                            )
                        )
                    )
                    .scalars()
                    .all()
                )

                paused_count = 0
                activated_count = 0
                game_id_to_raise = 0

                # 1. Сначала выключаем лоты у всех остальных аккаунтов группы (защита от бана за дубли)
                for l in lots:
                    if l.account_id == next_acc_id:
                        continue
                    acc = accounts.get(l.account_id)
                    if acc is None or acc.status != "active":
                        continue
                    try:
                        client = await self.account_manager._get_or_create_client(acc)
                        if client.user_id is None:
                            await client.start()
                        await set_funpay_lot_stock_and_active(
                            client,
                            node_id=group.node_id,
                            funpay_lot_id=l.funpay_lot_id,
                            active=False,
                        )
                        paused_count += 1
                    except Exception as exc:
                        logger.warning("Карусель: не удалось поставить на паузу лот #%s: %s", l.funpay_lot_id, exc)

                # 2. Включаем лоты на новом активном аккаунте и сразу поднимаем их в Топ-1
                active_acc = accounts.get(next_acc_id)
                raise_note = ""
                if active_acc is not None and active_acc.status == "active":
                    client = await self.account_manager._get_or_create_client(active_acc)
                    if client.user_id is None:
                        await client.start()

                    for l in lots:
                        if l.account_id != next_acc_id:
                            continue
                        if l.game_id > 0:
                            game_id_to_raise = l.game_id
                        if l.amount is not None and l.amount <= 0:
                            continue
                        try:
                            await set_funpay_lot_stock_and_active(
                                client,
                                node_id=group.node_id,
                                funpay_lot_id=l.funpay_lot_id,
                                active=True,
                            )
                            activated_count += 1
                        except Exception as exc:
                            logger.warning("Карусель: ошибка активации лота #%s: %s", l.funpay_lot_id, exc)

                    if game_id_to_raise > 0:
                        try:
                            res = await client.raise_lots(game_id_to_raise, group.node_id)
                            raise_note = f", поднятие: {res.message}"
                        except RaiseCooldownError as exc:
                            raise_note = f", кулдаун поднятия (~{exc.wait_seconds // 60} мин.)"
                        except FunPayError as exc:
                            raise_note = f", поднятие пропущено ({exc})"

                group.active_account_id = next_acc_id
                group.last_rotated_at = datetime.now(timezone.utc)
                acc_label = active_acc.label if active_acc else f"#{next_acc_id}"
                group.last_status = (
                    f"На смене: {acc_label} (активировано лотов: {activated_count}, "
                    f"на паузе у твинков: {paused_count}{raise_note})"
                )
                await db.commit()
                logger.info("Карусель '%s': %s", group.name, group.last_status)
                return {
                    "active_account_id": next_acc_id,
                    "status": group.last_status,
                }
