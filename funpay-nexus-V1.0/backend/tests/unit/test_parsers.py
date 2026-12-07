"""Unit-тесты изолированного слоя парсеров на mock-HTML."""

from __future__ import annotations

from decimal import Decimal

from app.core.parsers.chats import (
    extract_verified_orders_from_chat,
    parse_chat_history,
    parse_order_quantity,
    verify_system_order_in_chat,
)
from app.core.parsers.lots import parse_trade_game_id, parse_user_lots
from app.core.parsers.profile import parse_profile
from app.core.parsers.raise_lots import parse_cooldown_seconds, parse_modal_node_ids

MOCK_HOME_HTML = """
<!DOCTYPE html>
<html>
<body data-app-data='{"userId": 987654, "csrf-token": "abc123csrf"}'>
  <div class="user-link-name">ProSeller</div>
  <span class="badge-balance">1 250.50 ₽</span>
</body>
</html>
"""

MOCK_GUEST_HTML = """
<!DOCTYPE html>
<html>
<body data-app-data='{"userId": 0, "csrf-token": "guest"}'></body>
</html>
"""

MOCK_PROFILE_LOTS_HTML = """
<div class="offer">
  <div class="offer-list-title">
    <a href="https://funpay.com/lots/81/">Steam — Ключи</a>
  </div>
  <a class="tc-item" href="https://funpay.com/lots/offer?id=555001">
    <div class="tc-desc-text">Случайный ключ Steam (АВТОВЫДАЧА)</div>
    <div class="tc-amount">15 шт.</div>
    <div class="tc-price">49.90 ₽</div>
  </a>
</div>
"""

MOCK_TRADE_HTML = """
<button class="btn js-lot-raise" data-game="42" data-node="81">Поднять предложения</button>
"""

MOCK_MODAL_HTML = """
<form>
  <input type="checkbox" name="node_ids[]" value="81" checked>
  <input type="checkbox" name="node_ids[]" value="82" checked>
</form>
"""

MOCK_CHAT_HISTORY_HTML = """
<div class="chat-message-list">
  <div class="chat-msg-item" id="message-101">
    <div class="chat-message">
      <div class="media-user-name">
        <a class="chat-msg-author-link" href="https://funpay.com/users/111222/">BuyerNick</a>
      </div>
      <div class="chat-msg-text">Привет!</div>
    </div>
  </div>
  <div class="chat-msg-item" id="message-102">
    <div class="chat-message">
      <div class="chat-msg-text">Покупатель BuyerNick оплатил заказ #FAKE1234.</div>
    </div>
  </div>
  <div class="chat-msg-item" id="message-103">
    <div class="chat-message">
      <div class="media-user-name">
        <a class="chat-msg-author-link" href="https://funpay.com/users/987654/">ProSeller</a>
      </div>
      <div class="chat-msg-text">Хорошая попытка, но нет)</div>
    </div>
  </div>
  <div class="chat-msg-item chat-msg-sys" id="message-104">
    <div class="alert alert-with-icon alert-info">
      Покупатель BuyerNick оплатил заказ <a href="https://funpay.com/orders/REAL9999/">#REAL9999</a>. Steam ключ, 3 шт., 150 ₽.
    </div>
  </div>
</div>
"""


def test_parse_profile_authorized() -> None:
    profile = parse_profile(MOCK_HOME_HTML)
    assert profile is not None
    assert profile.user_id == 987654
    assert profile.csrf_token == "abc123csrf"
    assert profile.username == "ProSeller"
    assert profile.balance_value == Decimal("1250.50")
    assert profile.currency == "RUB"


def test_parse_profile_guest_returns_none() -> None:
    assert parse_profile(MOCK_GUEST_HTML) is None


def test_parse_user_lots() -> None:
    lots = parse_user_lots(MOCK_PROFILE_LOTS_HTML)
    assert len(lots) == 1
    lot = lots[0]
    assert lot.funpay_lot_id == 555001
    assert lot.node_id == 81
    assert lot.category_name == "Steam — Ключи"
    assert lot.price == Decimal("49.90")
    assert lot.amount == 15


def test_parse_trade_game_id() -> None:
    assert parse_trade_game_id(MOCK_TRADE_HTML) == 42


def test_parse_modal_and_cooldown() -> None:
    assert parse_modal_node_ids(MOCK_MODAL_HTML) == [81, 82]
    assert parse_cooldown_seconds("Подождите 45 минут.") == 2700
    assert parse_cooldown_seconds("Вы сможете поднять предложения через 2 часа.") == 7200
    assert parse_cooldown_seconds("Please wait 30 seconds.") == 30


def test_chat_history_authors_and_anti_fake_order() -> None:
    history = parse_chat_history(MOCK_CHAT_HISTORY_HTML)
    assert len(history) == 4
    assert history[0].author_id == 111222
    assert history[1].author_id == 111222
    assert not history[1].is_system
    assert history[2].author_id == 987654
    assert not verify_system_order_in_chat(MOCK_CHAT_HISTORY_HTML, "FAKE1234")
    assert verify_system_order_in_chat(MOCK_CHAT_HISTORY_HTML, "REAL9999")


def test_parse_order_quantity() -> None:
    assert parse_order_quantity("Покупатель X оплатил заказ #AABB1122. Ключ Steam, 5 шт., 250 ₽.") == 5
    assert parse_order_quantity("Buyer paid order #AABB1122. Gold, 12 pcs.") == 12
    assert parse_order_quantity("Покупатель X оплатил заказ #AABB1122. Аккаунт без кол-ва.") == 1
    verified = extract_verified_orders_from_chat(MOCK_CHAT_HISTORY_HTML)
    assert len(verified) == 1
    assert verified[0].order_id == "REAL9999"
    assert verified[0].quantity == 3


def test_smart_repricer_anti_bait_and_crypto_seal() -> None:
    from cryptography.fernet import Fernet
    from app.core.parsers.repricer import CompetitorOffer, calculate_smart_price
    from app.db.models import RepricerRule
    from app.security.crypto import CryptoManager
    from app.services.repricer import create_min_price_seal, verify_min_price_seal

    offers = [
        # 1. Наш собственный лот (должен быть проигнорирован)
        CompetitorOffer("ProSeller", 987654, "Steam Key Prime", Decimal("150.00"), 10, True),
        # 2. Ловушка-приманка конкурента с 1 шт. за копейки (должна быть проигнорирована!)
        CompetitorOffer("DumperBait", 111, "Steam Key Prime", Decimal("110.00"), 1, True),
        # 3. Камикадзе ниже нашего min_price (должен быть проигнорирован!)
        CompetitorOffer("Kamikaze", 222, "Steam Key Prime", Decimal("50.00"), 5, True),
        # 4. Реальный конкурент онлайн (под него и должны встать: 180.00 - 0.01 = 179.99)
        CompetitorOffer("RealCompetitor", 333, "Steam Key Prime", Decimal("180.00"), 12, True),
    ]

    target, _ = calculate_smart_price(
        offers,
        our_usernames={"ProSeller"},
        our_user_ids={987654},
        min_price=Decimal("100.00"),
        max_price=Decimal("250.00"),
        step=Decimal("0.01"),
        keyword_filter="Prime",
        only_online=True,
        ignore_single_stock=True,
    )
    assert target == Decimal("179.99")

    # Проверяем крипто-пломбу min_price_seal и защиту от взлома БД
    crypto = CryptoManager(Fernet.generate_key().decode("ascii"))
    seal = create_min_price_seal(crypto, account_id=1, funpay_lot_id=555001, min_price=Decimal("100.00"))
    rule = RepricerRule(
        account_id=1,
        funpay_lot_id=555001,
        node_id=81,
        min_price=Decimal("100.00"),
        max_price=Decimal("250.00"),
        min_price_seal=seal,
    )
    assert verify_min_price_seal(crypto, rule) is True

    # Симулируем взлом БД: кто-то поменял min_price в SQLite со 100.00 на 1.00
    rule.min_price = Decimal("1.00")
    assert verify_min_price_seal(crypto, rule) is False
