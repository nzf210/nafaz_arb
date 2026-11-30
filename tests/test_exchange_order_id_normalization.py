"""Regression tests for venue-native exchange order id extraction."""

from types import SimpleNamespace

import pytest

from executor.engine_order_intents import EngineOrderIntentMixin
from executor.models import OrderRecord
from executor.recovery_discovery import RecoveryDiscoveryMixin
from executor.exchange_common import (
    acknowledged_order_result,
    exchange_order_id_from,
    venue_client_order_id,
    _accepted_client_order_ids,
)
from executor.supabase import SupabaseWriter


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ({"id": "ccxt-1", "info": {"orderId": "raw-1"}}, "ccxt-1"),
        ({"info": {"orderId": 123456}}, "123456"),
        ({"info": {"ordId": "okx-ord-1"}}, "okx-ord-1"),
        ({"info": {"data": [{"ordId": "okx-nested-1"}]}}, "okx-nested-1"),
        ({"data": [{"orderId": "toko-nested-1"}]}, "toko-nested-1"),
        ({"info": {"clientId": "client-only", "clientOrderId": "client-only-2"}}, ""),
    ],
)
def test_exchange_order_id_from_venue_payloads(payload, expected):
    assert exchange_order_id_from(payload) == expected


def test_acknowledgement_promotes_tokocrypto_order_id_to_canonical_id():
    result = acknowledged_order_result(
        SimpleNamespace(id="tokocrypto"),
        {"info": {"orderId": 987654, "clientId": "venue-client-1"}},
        None,
        client_order_id=None,
    )
    assert result["id"] == "987654"


def test_acknowledgement_promotes_okx_ord_id_to_canonical_id():
    result = acknowledged_order_result(
        SimpleNamespace(id="okx"),
        {"info": {"ordId": "OKX-123"}},
        None,
        client_order_id=None,
    )
    assert result["id"] == "OKX-123"


class _Registry:
    def __init__(self):
        self.record = None

    async def register(self, record):
        self.record = record
        return record


class _Engine(EngineOrderIntentMixin):
    def __init__(self):
        self.order_registry = _Registry()
        self.config = SimpleNamespace(mock_mode=False)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("exchange", "order", "expected"),
    [
        ("tokocrypto", {"info": {"orderId": "T-100"}}, "T-100"),
        ("okx", {"info": {"ordId": "O-200"}}, "O-200"),
    ],
)
async def test_order_registry_persists_native_exchange_id(exchange, order, expected):
    engine = _Engine()
    order.update({"status": "open", "amount": 1.0, "filled": 0.0})
    record = await engine._register_order(
        "btc-usdt",
        "bot-client-1",
        order,
        exchange=exchange,
        market_type="spot",
        symbol="BTC/USDT",
        role="ENTRY",
        side="buy",
        order_type="limit",
        price=100.0,
        quantity=1.0,
    )
    assert record is not None
    assert record.exchange_order_id == expected


def test_supabase_order_analytics_persists_native_exchange_id():
    cfg = SimpleNamespace(
        enabled=True,
        url="https://example.supabase.co",
        key="sb_secret_test",
        outbox_path=":memory:",
    )
    writer = SupabaseWriter(cfg)
    assert writer.order(
        "btc-usdt",
        "spot_entry",
        "tokocrypto",
        "spot",
        "BTC/USDT",
        {"info": {"orderId": "T-300"}, "status": "open", "amount": 1.0},
        client_order_id="bot-client-2",
        is_mock=False,
    )
    pending = writer._outbox.pending(100)
    rows = [row for row in pending if row[1] == "orders"]
    assert rows
    assert rows[-1][3]["exchange_order_id"] == "T-300"


class _RecoveryHarness(RecoveryDiscoveryMixin):
    def __init__(self):
        self.order_registry = _Registry()

    def _match_position_by_catalogue(self, exchange, symbol):
        return "btc-usdt"

    def _position_id_for(self, pair_tag):
        return f"position:{pair_tag}"

    def _infer_role(self, pair_tag, market):
        return "ENTRY"


@pytest.mark.asyncio
async def test_recovery_backfills_missing_exchange_id_from_tokocrypto_venue_order():
    recovery = _RecoveryHarness()
    record = OrderRecord(
        local_order_id="existing-local-id",
        client_order_id="logical-client-id",
        exchange="tokocrypto",
        market_type="spot",
        symbol="BTC/USDT",
        order_role="ENTRY",
    )
    order = {
        "info": {"orderId": "T-RECOVERED-1", "clientId": "wire-client-id"},
        "clientOrderId": "wire-client-id",
        "symbol": "BTC/USDT",
    }

    linked, pair_tag = await recovery._complete_venue_record_link(
        record, order, "tokocrypto", "BTC/USDT", "spot"
    )

    assert pair_tag == "btc-usdt"
    assert linked.exchange_order_id == "T-RECOVERED-1"
    assert linked.venue_client_order_id == "wire-client-id"
    assert recovery.order_registry.record.exchange_order_id == "T-RECOVERED-1"


def test_mexc_logical_client_id_maps_to_stable_32_char_wire_id():
    exchange = SimpleNamespace(id="mexc")
    logical = "tokocrypto-spx-idr-spot-entry-12345678901234567890"
    wire = venue_client_order_id(exchange, logical)

    assert wire == venue_client_order_id(exchange, logical)
    assert len(wire) <= 32
    assert all(char.isalnum() or char in "-_" for char in wire)
    assert wire != logical
    assert wire in _accepted_client_order_ids(exchange, logical)
    assert logical in _accepted_client_order_ids(exchange, logical)


@pytest.mark.asyncio
async def test_mexc_spot_entry_uses_venue_wire_client_order_id():
    from executor.exchange_orders import ExchangeOrderMixin
    from executor.quantity import AmountSpec

    class FakeMEXCSpot:
        id = "mexc"

        def __init__(self):
            self.params = None

        async def create_limit_buy_order(self, symbol, amount, price, params):
            self.params = dict(params)
            return {
                "id": "mexc-spot-order-1",
                "clientOrderId": params["clientOrderId"],
                "status": "open",
                "amount": amount,
                "filled": 0.0,
                "price": price,
            }

    class Harness(ExchangeOrderMixin):
        def __init__(self):
            self.local = FakeMEXCSpot()
            self._local_broker_prefix = ""

        async def _resolve_symbol(self, exchange, symbol, market_kind):
            return symbol

    engine = Harness()
    logical = "tokocrypto-spx-idr-spot-entry-12345678901234567890"
    await engine.place_local_limit_buy(
        "BTC/USDT", 0.002, 100.0,
        client_order_id=logical,
        amount_spec=AmountSpec("BASE", 0.001, 0.001, 1.0),
    )

    wire = engine.local.params["clientOrderId"]
    assert wire == venue_client_order_id(SimpleNamespace(id="mexc"), logical)
    assert len(wire) <= 32
    assert all(char.isalnum() or char in "-_" for char in wire)


@pytest.mark.asyncio
async def test_mexc_futures_short_uses_venue_wire_client_order_id():
    from executor.exchange_futures import ExchangeFuturesMixin
    from executor.quantity import AmountSpec

    class FakeMEXCFutures:
        id = "mexc"

        def __init__(self):
            self.params = None

        async def create_market_sell_order(self, symbol, amount, params):
            self.params = dict(params)
            return {
                "id": "mexc-futures-order-1",
                "clientOrderId": params["clientOrderId"],
                "status": "open",
                "amount": amount,
                "filled": 0.0,
            }

    class Harness(ExchangeFuturesMixin):
        def __init__(self):
            self.global_fut = FakeMEXCFutures()
            self._global_broker_prefix = ""
            self._global_scope = "mexc"

        async def _resolve_symbol(self, exchange, symbol, market_kind):
            return symbol

    engine = Harness()
    logical = "tokocrypto-spx-idr-futures-hedge-12345678901234567890"
    await engine.open_global_short_market(
        "BTC/USDT:USDT",
        0.001,
        client_order_id=logical,
        amount_spec=AmountSpec("CONTRACT", 1, 1, 0.001),
    )

    wire = engine.global_fut.params["clientOrderId"]
    assert engine.global_fut.params["reduceOnly"] is False
    assert wire == venue_client_order_id(SimpleNamespace(id="mexc"), logical)
    assert len(wire) <= 32
    assert all(char.isalnum() or char in "-_" for char in wire)


@pytest.mark.asyncio
async def test_mexc_direct_recovery_tries_deterministic_wire_id_after_logical_id():
    from executor.exchange_common import _find_order_by_client_id

    logical = "tokocrypto-spx-idr-futures-hedge-12345678901234567890"
    exchange = SimpleNamespace(id="mexc", calls=[])

    async def fetch_order_by_client_id(client_order_id, symbol):
        exchange.calls.append(client_order_id)
        if client_order_id == venue_client_order_id(exchange, logical):
            return {
                "id": "mexc-direct-1",
                "clientOrderId": client_order_id,
                "symbol": symbol,
                "status": "open",
                "filled": 0.0,
            }
        return None

    exchange.fetch_order_by_client_id = fetch_order_by_client_id
    found = await _find_order_by_client_id(exchange, "BTC/USDT:USDT", logical)

    wire = venue_client_order_id(exchange, logical)
    assert exchange.calls == [logical, wire]
    assert found is not None
    assert found["id"] == "mexc-direct-1"


def test_okx_logical_client_id_maps_to_recoverable_wire_id():
    exchange = SimpleNamespace(id="okx")
    logical = "btc-usdt-swap-futures-hedge-12345678901234567890"
    wire = venue_client_order_id(exchange, logical)
    assert len(wire) == 32
    assert wire.isalnum()
    assert wire in _accepted_client_order_ids(exchange, logical)
    assert logical in _accepted_client_order_ids(exchange, logical)


@pytest.mark.asyncio
async def test_futures_short_submit_uses_okx_wire_client_id():
    from executor.exchange_futures import ExchangeFuturesMixin
    from executor.quantity import AmountSpec

    class FakeOKX:
        id = "okx"

        def __init__(self):
            self.params = None

        async def create_market_sell_order(self, symbol, amount, params):
            self.params = dict(params)
            return {
                "id": "okx-order-1",
                "clientOrderId": params["clientOrderId"],
                "status": "open",
                "amount": amount,
                "filled": 0.0,
            }

    class Harness(ExchangeFuturesMixin):
        def __init__(self):
            self.global_fut = FakeOKX()
            self._global_broker_prefix = ""
            self._global_scope = "okx"

        async def _resolve_symbol(self, exchange, symbol, market_kind):
            return symbol

    engine = Harness()
    logical = "btc-usdt-swap-futures-hedge-12345678901234567890"
    await engine.open_global_short_market(
        "BTC/USDT:USDT",
        0.001,
        client_order_id=logical,
        amount_spec=AmountSpec("CONTRACT", 1, 1, 0.001),
    )
    wire = engine.global_fut.params["clientOrderId"]
    assert engine.global_fut.params["reduceOnly"] is False
    assert wire == venue_client_order_id(SimpleNamespace(id="okx"), logical)
    assert len(wire) == 32
    assert wire.isalnum()


@pytest.mark.asyncio
async def test_okx_direct_recovery_tries_deterministic_wire_id_after_logical_id():
    from executor.exchange_common import _find_order_by_client_id

    logical = "btc-usdt-swap-futures-hedge-12345678901234567890"
    exchange = SimpleNamespace(id="okx", calls=[])

    async def fetch_order_by_client_id(client_order_id, symbol):
        exchange.calls.append(client_order_id)
        if client_order_id == venue_client_order_id(exchange, logical):
            return {
                "id": "okx-direct-1",
                "clientOrderId": client_order_id,
                "symbol": symbol,
                "status": "open",
                "filled": 0.0,
            }
        return None

    exchange.fetch_order_by_client_id = fetch_order_by_client_id
    found = await _find_order_by_client_id(exchange, "BTC/USDT:USDT", logical)

    wire = venue_client_order_id(exchange, logical)
    assert exchange.calls == [logical, wire]
    assert found is not None
    assert found["id"] == "okx-direct-1"


@pytest.mark.asyncio
async def test_okx_permission_probe_reads_permission_without_creating_orders():
    from executor.exchange_futures import ExchangeFuturesMixin

    class FakeOKX:
        id = "okx"

        def __init__(self, perm):
            self.perm = perm
            self.create_endpoint_calls = 0

        async def privateGetAccountConfig(self):
            return {"data": [{"perm": self.perm, "acctLv": "2"}]}

        async def privatePostTradeOrder(self, _payload):
            self.create_endpoint_calls += 1
            raise AssertionError("startup permission probe must not POST an order")

    class Harness(ExchangeFuturesMixin):
        def __init__(self, perm):
            self.global_fut = FakeOKX(perm)

    allowed, _ = await Harness("read_only,trade").probe_short_tradability("BTC/USDT:USDT")
    assert allowed is True

    denied, reason = await Harness("read_only").probe_short_tradability("BTC/USDT:USDT")
    assert denied is False
    assert "read_only" in reason


@pytest.mark.asyncio
async def test_okx_permission_probe_does_not_halt_when_read_is_unavailable():
    from executor.exchange_futures import ExchangeFuturesMixin

    class BrokenOKX:
        id = "okx"

        async def privateGetAccountConfig(self):
            raise RuntimeError("network down")

    class Harness(ExchangeFuturesMixin):
        def __init__(self):
            self.global_fut = BrokenOKX()

    # An unreadable probe must defer to the real hedge attempt, not fabricate
    # a permission denial that halts the venue for every pair.
    allowed, _ = await Harness().probe_short_tradability("BTC/USDT:USDT")
    assert allowed is True



@pytest.mark.asyncio
async def test_futures_short_close_wrapper_always_sets_reduce_only_true():
    from executor.exchange_futures import ExchangeFuturesMixin
    from executor.quantity import AmountSpec

    class FakeOKX:
        id = "okx"

        def __init__(self):
            self.params = None

        async def create_market_buy_order(self, symbol, amount, params):
            self.params = dict(params)
            return {
                "id": "okx-close-order-1",
                "clientOrderId": params["clientOrderId"],
                "status": "closed",
                "amount": amount,
                "filled": amount,
            }

    class Harness(ExchangeFuturesMixin):
        def __init__(self):
            self.global_fut = FakeOKX()
            self._global_broker_prefix = ""
            self._global_scope = "okx"

        async def _resolve_symbol(self, exchange, symbol, market_kind):
            return symbol

    engine = Harness()
    await engine.close_global_short_market(
        "BTC/USDT:USDT",
        0.001,
        client_order_id="btc-close-123",
        amount_spec=AmountSpec("CONTRACT", 1, 1, 0.001),
    )
    assert engine.global_fut.params["reduceOnly"] is True
