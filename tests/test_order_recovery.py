"""Regression tests for universal order recovery after restart.

Every test builds a fresh engine against a fake Redis and a mocked exchange, so
no live order is ever placed. The scenarios mirror the failure modes that lose
bot orders:

* pending spot BUY / SELL and futures hedges after a restart
* partial fills and cancel-pending orders
* exchange orders with an empty Redis cache, with only a Supabase record, and
  with a Redis record the exchange has already filled
* disagreeing status between database and exchange
* venue API timeouts during recovery
* duplicate/repeated recovery that must not create new orders or positions
"""

import asyncio
import json
import time
from unittest.mock import AsyncMock

import pytest

from executor.config import ExecutorConfig
from executor.engine import ArbitrageEngine
from executor.models import (
    ActivePosition,
    OrderRecord,
    OrderRole,
    PositionState,
    RecoveryStatus,
)
from executor.order_registry import UniversalOrderRegistry
from executor.quantity import AmountSpec

from tests.conftest import MockExchangeClient

PAIR_TAG = "indodax:btc_idr__binance:btc_usdt"

# Venue rules and the FX snapshot an entry needs to be hedgeable after a restart.
LOCAL_SPEC = {"unit": "BASE", "step": 0.00000001, "min": 0.00000001, "base_per_unit": 1.0}
GLOBAL_SPEC = {"unit": "BASE", "step": 0.00000001, "min": 0.00000001, "base_per_unit": 1.0}
ENTRY_CONTEXT = {
    "usdt_idr_rate": 16_000.0,
    "fx_rate_timestamp_ms": 1_700_000_000_000,
    "global_ask_usdt": 65_000.0,
    "global_symbol": "BTCUSDT",
    "base_asset": "BTC",
    "quote_asset": "IDR",
    "cancel_threshold_usdt": 60_000.0,
    "min_entry_spread_pct": 0.1,
    "base_target_exit_spread_pct": 0.3,
    "current_funding_rate": 0.0003,
    "next_funding_time_ms": 1_700_003_600_000,
    "spot_cost_usdt": 62.5,
    "futures_margin_usdt": 62.5,
}

def _engine(fake_redis, client=None, mock_mode=True):
    return ArbitrageEngine(
        config=ExecutorConfig(mock_mode=mock_mode),
        client=client or MockExchangeClient(),
        redis_client=fake_redis,
    )

def _position(qty: float = 0.01, **overrides) -> ActivePosition:
    data = dict(
        local_exchange="indodax",
        global_exchange="binance",
        symbol="btc_idr",
        base_asset="BTC",
        global_symbol="BTCUSDT",
        entry_price_idr=1_000_000_000.0,
        short_entry_usdt=65_000.0,
        qty=qty,
        initial_qty=qty,
        local_amount_spec=AmountSpec.from_dict(LOCAL_SPEC),
        global_amount_spec=AmountSpec.from_dict(GLOBAL_SPEC),
        local_price_tick=1.0,
        opened_at_ms=1_700_000_000_000,
    )
    data.update(overrides)
    return ActivePosition(**data)

def intent_exchange_venue(record):
    """Venue name a spot record's client-order-id alias is keyed under.

    The alias store keys on the resolved venue name plus the record's own
    exchange, so a test seeding an alias must use exactly that pair.
    """
    return str(getattr(record, "exchange", "") or "")


def _entry_record(client_order_id="btc-idr-entry-7", exchange_order_id="501", **overrides):
    data = dict(
        local_order_id=OrderRecord.local_id_for("indodax", client_order_id, exchange_order_id),
        client_order_id=client_order_id,
        exchange_order_id=exchange_order_id,
        pair_key=PAIR_TAG,
        position_id=f"position:{PAIR_TAG}",
        exchange="indodax",
        market_type="spot",
        symbol="btc_idr",
        side="buy",
        order_type="limit",
        order_role=OrderRole.ENTRY.value,
        price=1_000_000_000.0,
        original_quantity=0.01,
        filled_quantity=0.0,
        remaining_quantity=0.01,
        local_amount_spec=LOCAL_SPEC,
        global_amount_spec=GLOBAL_SPEC,
        recovery_context=ENTRY_CONTEXT,
    )
    data.update(overrides)
    return OrderRecord(**data)

def _venue_order(**overrides):
    order = {
        "id": "501",
        "clientOrderId": "btc-idr-entry-7",
        "symbol": "btc_idr",
        "side": "buy",
        "type": "limit",
        "amount": 0.01,
        "price": 1_000_000_000.0,
        "filled": 0.0,
        "status": "open",
    }
    order.update(overrides)
    return order

async def _build(fake_redis, client=None, mock_mode=True):
    engine = _engine(fake_redis, client, mock_mode)
    await engine.supabase.start()
    return engine

# --------------------------------------------------------------- pending entry

@pytest.mark.asyncio
@pytest.mark.parametrize(
    "venue_order",
    [
        {"id": "501", "status": "open"},
        {"id": "501", "status": "canceled", "filled": None},
        {"id": "different-order", "status": "open", "filled": 0.0},
        {"status": "open", "filled": 0.0},
        {"id": "501", "status": "open", "filled": float("nan")},
        {"id": "501", "status": "open", "filled": -0.001},
    ],
)
async def test_pending_entry_recovery_rejects_incomplete_or_mismatched_order_snapshot(
    fake_redis, venue_order
):
    """Legacy pending-entry recovery must not infer zero fill or adopt another order."""
    client = MockExchangeClient()

    async def fetch_local_order(order_id, symbol):
        return venue_order

    client.fetch_local_order = fetch_local_order
    engine = await _build(fake_redis, client)

    assert await engine._resolve_venue_order_state("501", "btc_idr", PAIR_TAG) == (
        "unknown",
        None,
    )


@pytest.mark.asyncio
async def test_restart_adopts_pending_spot_buy_from_registry(fake_redis):
    """A resting spot BUY with no Redis pending-entry key is re-adopted."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order()
    engine = await _build(fake_redis, client)
    await engine.order_registry.register(_entry_record())

    await engine._run_order_recovery()

    assert PAIR_TAG in engine.pending_entry_orders
    adopted = engine.pending_entry_orders[PAIR_TAG]
    assert adopted["order_id"] == "501"
    assert adopted["usdt_idr_rate"] == 16_000.0
    assert engine.states[PAIR_TAG] == PositionState.ENTRY_PENDING
    # The re-adopted order must itself survive another restart.
    persisted = await fake_redis.get("arb:pending_entry:" + PAIR_TAG)
    assert persisted is not None
    assert json.loads(persisted)["order_id"] == "501"

@pytest.mark.asyncio
async def test_restart_links_order_with_no_local_record(fake_redis):
    """Redis lost the order entirely: its market still links it to the position."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order()
    engine = await _build(fake_redis, client)
    await fake_redis.set(f"arb:active_pos:{PAIR_TAG}", json.dumps(_position().to_dict()))

    await engine._recover_active_positions()
    await engine._run_order_recovery()

    linked = await engine.order_registry.find_by_exchange_id("indodax", "501")
    assert linked is not None
    assert linked.pair_key == PAIR_TAG
    assert await engine.order_registry.orphans() == {}
    assert engine._entry_blocked is False

@pytest.mark.asyncio
async def test_restart_with_no_positions_and_no_records_yields_orphan(fake_redis):
    """With nothing tracked at all, a venue order cannot be adopted: orphan."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order()
    engine = await _build(fake_redis, client)

    await engine._run_order_recovery()

    orphans = await engine.order_registry.orphans()
    assert len(orphans) == 1
    orphan = next(iter(orphans.values()))
    assert orphan["exchange_order_id"] == "501"
    assert orphan["scope"] == "indodax:btc_idr"
    assert PAIR_TAG not in engine.pending_entry_orders

@pytest.mark.asyncio
async def test_pair_incident_without_position_is_cleared_instead_of_stalling_forever(fake_redis):
    """The halt used to outlive the order: no position means no clear path existed."""
    engine = await _build(fake_redis, MockExchangeClient())
    engine.active_positions.clear()
    engine.pending_entry_orders.clear()
    engine.states[PAIR_TAG] = PositionState.RECONCILIATION_REQUIRED
    engine._recovery_pending_orders = []
    engine._recovery_scope_halts[PAIR_TAG] = "unverifiable order after restart"

    cleared = await engine._clear_resolved_pair_failure(PAIR_TAG)

    assert cleared is True
    assert engine.states[PAIR_TAG] == PositionState.IDLE
    assert PAIR_TAG not in engine._recovery_scope_halts
    assert PAIR_TAG not in engine._failure_reasons


@pytest.mark.asyncio
async def test_restart_links_exchange_order_to_position_by_client_id(fake_redis):
    """An exchange order is linked to its position through the client order id."""
    client = MockExchangeClient()
    client.orders["601"] = _venue_order(id="601", clientOrderId="btc-idr-exit-9", side="sell")
    engine = await _build(fake_redis, client)
    await fake_redis.set(f"arb:active_pos:{PAIR_TAG}", json.dumps(_position().to_dict()))
    await engine._recover_active_positions()

    record = OrderRecord(
        local_order_id=OrderRecord.local_id_for("indodax", "btc-idr-exit-9", ""),
        client_order_id="btc-idr-exit-9",
        exchange_order_id="",
        pair_key=PAIR_TAG,
        exchange="indodax",
        market_type="spot",
        symbol="btc_idr",
        side="sell",
        order_role=OrderRole.EXIT_SPOT.value,
        price=1_002_000_000.0,
        original_quantity=0.01,
        local_amount_spec=LOCAL_SPEC,
    )
    await engine.order_registry.register(record)

    await engine._run_order_recovery()

    assert PAIR_TAG in engine.pending_exit_orders
    assert engine.pending_exit_orders[PAIR_TAG]["order_id"] == "601"
    assert await engine.order_registry.orphans() == {}

# ------------------------------------------------------------ pending spot sell

@pytest.mark.asyncio
async def test_restart_adopts_pending_spot_sell(fake_redis):
    """A resting spot SELL is restored as EXIT_PENDING for its position."""
    client = MockExchangeClient()
    client.orders["701"] = _venue_order(
        id="701", clientOrderId="btc-idr-exit-3", side="sell", price=1_002_000_000.0
    )
    engine = await _build(fake_redis, client)
    await fake_redis.set(f"arb:active_pos:{PAIR_TAG}", json.dumps(_position().to_dict()))
    await engine._recover_active_positions()
    await engine.order_registry.register(
        OrderRecord(
            local_order_id=OrderRecord.local_id_for("indodax", "btc-idr-exit-3", "701"),
            client_order_id="btc-idr-exit-3",
            exchange_order_id="701",
            pair_key=PAIR_TAG,
            exchange="indodax",
            market_type="spot",
            symbol="btc_idr",
            side="sell",
            order_role=OrderRole.EXIT_SPOT.value,
            price=1_002_000_000.0,
            original_quantity=0.01,
            local_amount_spec=LOCAL_SPEC,
        )
    )

    await engine._run_order_recovery()

    assert engine.pending_exit_orders[PAIR_TAG]["order_id"] == "701"
    assert engine.states[PAIR_TAG] == PositionState.EXIT_PENDING

# ----------------------------------------------------------------- futures leg

@pytest.mark.asyncio
async def test_restart_restores_futures_short_and_hedge_record(fake_redis):
    """A futures SHORT position and its hedge record survive a restart."""
    client = MockExchangeClient()
    engine = await _build(fake_redis, client)
    await fake_redis.set(f"arb/active_pos", "ignored")
    await fake_redis.set(f"arb:active_pos:{PAIR_TAG}", json.dumps(_position().to_dict()))
    await engine.order_registry.register(
        OrderRecord(
            local_order_id=OrderRecord.local_id_for("binance", "btc-usdt-hedge-4", "801"),
            client_order_id="btc-usdt-hedge-4",
            exchange_order_id="801",
            pair_key=PAIR_TAG,
            exchange="binance",
            market_type="perpetual",
            symbol="BTCUSDT",
            side="sell",
            order_type="market",
            order_role=OrderRole.HEDGE.value,
            price=65_000.0,
            original_quantity=0.01,
            filled_quantity=0.01,
            status="closed",
            reduce_only=False,
            global_amount_spec=GLOBAL_SPEC,
        )
    )

    await engine._run_order_recovery()
    await engine._recover_active_positions()

    assert PAIR_TAG in engine.active_positions
    # A terminal hedge is reconciled and retired, not left pending.
    assert await engine.order_registry.pending_recovery_ids() == {}
    assert engine._entry_blocked is False

@pytest.mark.asyncio
async def test_restart_reconciles_futures_buy_close(fake_redis):
    """A filled futures BUY (short close) is reconciled against its position."""
    client = MockExchangeClient()
    engine = await _build(fake_redis, client)
    await fake_redis.set(f"arb:active_pos:{PAIR_TAG}", json.dumps(_position().to_dict()))

    record = OrderRecord(
        local_order_id=OrderRecord.local_id_for("binance", "btc-usdt-unwind-5", "901"),
        client_order_id="btc-usdt-unwind-5",
        exchange_order_id="901",
        pair_key=PAIR_TAG,
        exchange="binance",
        market_type="perpetual",
        symbol="BTCUSDT",
        side="buy",
        order_type="market",
        order_role=OrderRole.EXIT_FUTURES.value,
        original_quantity=0.01,
        filled_quantity=0.01,
        status="open",
        reduce_only=True,
        global_amount_spec=GLOBAL_SPEC,
    )
    await engine.order_registry.register(record)
    client.orders["901"] = {
        "id": "901", "symbol": "BTCUSDT", "status": "closed", "filled": 0.01, "amount": 0.01,
    }

    await engine._recover_active_positions()
    await engine._run_order_recovery()

    retired = await engine.order_registry.load(record.local_order_id)
    assert retired.status == "closed"
    assert retired.filled_quantity == pytest.approx(0.01)
    assert retired.hedged_quantity == pytest.approx(0.01)
    assert PAIR_TAG not in engine.active_positions
    assert await fake_redis.get(f"arb:active_pos:{PAIR_TAG}") is None
    assert engine.states[PAIR_TAG] == PositionState.CLOSED

# --------------------------------------------------------------- partial fill

@pytest.mark.asyncio
async def test_restart_restores_partial_fill_state(fake_redis):
    """A partially filled resting entry is restored as ENTRY_PARTIAL."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order(filled=0.004)
    engine = await _build(fake_redis, client)
    await engine.order_registry.register(_entry_record(filled_quantity=0.004))

    await engine._run_order_recovery()

    assert engine.states[PAIR_TAG] == PositionState.ENTRY_PARTIAL
    assert engine.pending_entry_orders[PAIR_TAG]["filled"] == pytest.approx(0.004)

@pytest.mark.asyncio
async def test_restart_hedges_final_partial_fill_of_cancelled_entry(fake_redis):
    """A cancelled entry with a final partial fill is hedged, not forgotten."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order(filled=0.004, status="canceled")
    engine = await _build(fake_redis, client)
    await engine.order_registry.register(_entry_record())

    await engine._run_order_recovery()

    assert len(client.global_short_sells) == 1
    assert client.global_short_sells[0]["amount"] == pytest.approx(0.004)
    assert PAIR_TAG in engine.active_positions
    assert engine.active_positions[PAIR_TAG].qty == pytest.approx(0.004)

# -------------------------------------------------------------- cancel pending

@pytest.mark.asyncio
async def test_restart_clears_cancelled_entry_without_fill(fake_redis):
    """A cancelled entry with no fill releases the pair without side effects."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order(status="canceled")
    engine = await _build(fake_redis, client)
    await engine.order_registry.register(_entry_record())

    await engine._run_order_recovery()

    assert PAIR_TAG not in engine.pending_entry_orders
    assert client.global_short_sells == []
    assert client.placed_sells == []
    assert engine.states.get(PAIR_TAG, PositionState.IDLE) == PositionState.IDLE
    assert engine._entry_blocked is False

# ----------------------------------------------------------- source of truth

@pytest.mark.asyncio
async def test_exchange_order_with_supabase_record_only(fake_redis):
    """Redis is empty but Supabase holds the record: the order is re-adopted."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order()
    engine = await _build(fake_redis, client)

    async def durable_rows(limit: int = 500):
        record = _entry_record()
        return [{
            "local_order_id": record.local_order_id,
            "client_order_id": record.client_order_id,
            "exchange_order_id": record.exchange_order_id,
            "pair_key": record.pair_key,
            "position_key": record.position_id,
            "exchange_name": record.exchange,
            "market_type": record.market_type,
            "order_role": record.order_role,
            "symbol": record.symbol,
            "side": record.side,
            "order_type": record.order_type,
            "status": record.status,
            "requested_qty": record.original_quantity,
            "filled_qty": record.filled_quantity,
            "remaining_qty": record.remaining_quantity,
            "limit_price": record.price,
            "reduce_only": False,
            "recovery_status": RecoveryStatus.MANAGED.value,
            "is_mock": True,
            "raw_payload": {
                "local_amount_spec": LOCAL_SPEC,
                "global_amount_spec": GLOBAL_SPEC,
                "recovery_context": ENTRY_CONTEXT,
            },
        }]

    engine.supabase.fetch_open_order_records = durable_rows

    await engine._run_order_recovery()

    assert PAIR_TAG in engine.pending_entry_orders
    assert engine.pending_entry_orders[PAIR_TAG]["usdt_idr_rate"] == 16_000.0

@pytest.mark.asyncio
async def test_redis_record_but_exchange_already_filled(fake_redis):
    """Redis says OPEN, the exchange says FILLED: the exchange wins."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order(filled=0.01, status="closed")
    engine = await _build(fake_redis, client)
    record = _entry_record()
    await engine.order_registry.register(record)

    await engine._run_order_recovery()

    stored = await engine.order_registry.load(record.local_order_id)
    assert stored.status == "closed"
    assert stored.filled_quantity == pytest.approx(0.01)
    # The fill is hedged through the normal lifecycle rather than dropped.
    assert len(client.global_short_sells) == 1
    assert PAIR_TAG in engine.active_positions

@pytest.mark.asyncio
async def test_database_and_exchange_status_disagree(fake_redis):
    """A disagreement is resolved in favour of the venue, with an audit trail."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order(status="canceled")
    engine = await _build(fake_redis, client)
    record = _entry_record(status="open")
    await engine.order_registry.register(record)

    await engine._run_order_recovery()

    stored = await engine.order_registry.load(record.local_order_id)
    assert stored.status == "canceled"
    assert await engine.order_registry.pending_recovery_ids() == {}

@pytest.mark.asyncio
async def test_exchange_api_timeout_during_recovery_blocks_entries(fake_redis):
    """A venue timeout leaves the order unverified and blocks new entries."""
    client = MockExchangeClient()

    async def timeout(order_id, symbol):
        raise TimeoutError("exchange API timed out")

    client.fetch_local_order = timeout
    engine = await _build(fake_redis, client)
    record = _entry_record()
    await engine.order_registry.register(record)

    await engine._run_order_recovery()

    pending = await engine.order_registry.pending_recovery_ids()
    assert record.local_order_id in pending
    assert engine._entry_blocked is True
    assert engine.states[PAIR_TAG] == PositionState.RECONCILIATION_REQUIRED
    assert engine.status_snapshot()["failures"][PAIR_TAG]["reason"] == "ORDER_RECOVERY_UNVERIFIED"

@pytest.mark.asyncio
async def test_open_order_sweep_failure_blocks_only_that_venue(fake_redis):
    """If the venue cannot list orders, entry is gated for that venue only."""
    client = MockExchangeClient()

    async def failing_sweep(symbol=None, amount_spec=None):
        raise TimeoutError("open orders unavailable")

    client.fetch_local_open_orders = failing_sweep
    engine = await _build(fake_redis, client)

    await engine._run_order_recovery()

    assert engine._entry_blocked is True
    assert any(key.startswith("indodax") for key in engine._recovery_scope_halts)
    # Monitoring/exit paths stay usable: only entry is gated.
    assert engine._recovery_complete is not True or engine._entry_blocked is True

# ------------------------------------------------------------- idempotency

@pytest.mark.asyncio
async def test_duplicate_recovery_creates_no_new_orders(fake_redis):
    """Running recovery twice must not place, replace or duplicate anything."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order()
    engine = await _build(fake_redis, client)
    await engine.order_registry.register(_entry_record())

    await engine._run_order_recovery()
    first_pass_entries = dict(engine.pending_entry_orders)
    await engine._run_order_recovery()
    await engine._run_order_recovery()

    assert engine.pending_entry_orders.keys() == first_pass_entries.keys()
    assert client.placed_buys == []
    assert client.placed_sells == []
    assert client.cancelled_orders == []
    assert client.global_short_sells == []

@pytest.mark.asyncio
async def test_repeated_restart_creates_no_duplicate_positions(fake_redis):
    """Three restarts with a filled partial entry yield one hedged position."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order(filled=0.004, status="canceled")

    for _ in range(3):
        engine = await _build(fake_redis, client)
        await engine.order_registry.register(_entry_record())
        await engine._run_order_recovery()

    assert len(client.global_short_sells) == 1
    assert len(client.placed_sells) == 0
    active = json.loads(await fake_redis.get(f"arb:active_pos:{PAIR_TAG}"))
    assert active["qty"] == pytest.approx(0.004)

# ------------------------------------------------------------- orphan handling

@pytest.mark.asyncio
async def test_unlinkable_order_becomes_orphan_without_side_effects(fake_redis):
    """An order with no bot position is flagged, never adopted or cancelled."""
    client = MockExchangeClient()
    client.orders["999"] = _venue_order(
        id="999", clientOrderId="unknown-order", symbol="eth_idr"
    )
    engine = await _build(fake_redis, client)

    await engine._run_order_recovery()

    orphans = await engine.order_registry.orphans()
    assert len(orphans) == 1
    orphan = next(iter(orphans.values()))
    assert orphan["exchange_order_id"] == "999"
    assert orphan["scope"] == "indodax:eth_idr"
    # Never touched: no adopt, no cancel, no replacement order.
    assert client.cancelled_orders == []
    assert client.placed_buys == []
    assert client.placed_sells == []
    # Entry gated on the affected market, monitoring still available.
    assert engine._entry_blocked is True
    assert "indodax:eth_idr" in engine._recovery_scope_halts

@pytest.mark.asyncio
async def test_orphan_halts_only_affected_market(fake_redis):
    """An ETH orphan must not block a healthy BTC pair."""
    client = MockExchangeClient()
    client.orders["999"] = _venue_order(
        id="999", clientOrderId="unknown-order", symbol="eth_idr"
    )
    engine = await _build(fake_redis, client)
    engine._pair_infos[PAIR_TAG] = type("Info", (), {
        "local_exchange": "indodax",
        "global_exchange": "binance",
        "local_symbol": "btc_idr",
        "global_symbol": "BTCUSDT",
        "base_asset": "BTC",
        "quote_asset": "IDR",
    })()

    await engine._run_order_recovery()

    assert engine._venue_halted_reason(PAIR_TAG) == ""
    assert "eth_idr" in engine._venue_halted_reason("indodax:eth_idr")

@pytest.mark.asyncio
async def test_orphan_manual_reconciliation_clears_halt(fake_redis):
    """Operator reconciliation is the only way an orphan gate comes down."""
    client = MockExchangeClient()
    client.orders["999"] = _venue_order(
        id="999", clientOrderId="unknown-order", symbol="eth_idr"
    )
    engine = await _build(fake_redis, client)
    await engine._run_order_recovery()
    orphan_id = next(iter(await engine.order_registry.orphans()))

    # Operator acknowledgement alone is insufficient while the venue order
    # is still open. A terminal zero-fill exchange response is required.
    assert await engine.resolve_orphan_order(orphan_id, reason="OPERATOR_REVIEW") is False
    assert engine._entry_blocked is True
    assert await engine.order_registry.orphans()

    client.orders["999"]["status"] = "canceled"
    assert await engine.resolve_orphan_order(orphan_id, reason="OPERATOR_REVIEW") is True

    assert engine._recovery_scope_halts == {}
    assert engine._entry_blocked is False
    assert await engine.order_registry.orphans() == {}


@pytest.mark.asyncio
async def test_orphan_resolution_does_not_clear_scope_with_another_orphan(fake_redis):
    """Resolving one orphan cannot release a scope still owned by another orphan."""
    client = MockExchangeClient()
    client.orders["999"] = _venue_order(
        id="999", clientOrderId="unknown-order-1", symbol="eth_idr"
    )
    client.orders["1000"] = _venue_order(
        id="1000", clientOrderId="unknown-order-2", symbol="eth_idr"
    )
    engine = await _build(fake_redis, client)
    await engine._run_order_recovery()
    orphans = await engine.order_registry.orphans()
    first_id = next(iter(orphans))

    first = orphans[first_id]
    client.orders[first["exchange_order_id"]]["status"] = "canceled"
    assert await engine.resolve_orphan_order(first_id, reason="OPERATOR_REVIEW") is True

    assert engine._recovery_scope_halts
    assert engine._entry_blocked is True
    assert len(await engine.order_registry.orphans()) == 1

@pytest.mark.asyncio
async def test_orphan_registration_is_idempotent(fake_redis):
    """Re-detecting the same orphan does not create a second record."""
    client = MockExchangeClient()
    client.orders["999"] = _venue_order(
        id="999", clientOrderId="unknown-order", symbol="eth_idr"
    )
    engine = await _build(fake_redis, client)

    await engine._run_order_recovery()
    await engine._run_order_recovery()

    assert len(await engine.order_registry.orphans()) == 1

# --------------------------------------------------------------- registry unit

@pytest.mark.asyncio
async def test_registry_indexes_exchange_and_client_ids(fake_redis):
    """Both lookup indexes resolve to the same deterministic record."""
    registry = UniversalOrderRegistry(fake_redis)
    record = await registry.register(_entry_record())

    by_exchange = await registry.find_by_exchange_id("indodax", "501")
    by_client = await registry.find_by_client_id("indodax", "btc-idr-entry-7")

    assert by_exchange.local_order_id == record.local_order_id
    assert by_client.local_order_id == record.local_order_id

@pytest.mark.asyncio
async def test_registry_retires_terminal_records_only(fake_redis):
    """Terminal orders leave the recovery index; open orders stay."""
    registry = UniversalOrderRegistry(fake_redis)
    open_record = await registry.register(_entry_record())
    closed_record = await registry.register(
        _entry_record(client_order_id="done-1", exchange_order_id="777", status="closed")
    )

    active = await registry.active_records()

    assert open_record.local_order_id in active
    assert closed_record.local_order_id not in active
    # The lifecycle record is retained for audit even after retirement.
    assert await registry.load(closed_record.local_order_id) is not None

@pytest.mark.asyncio
async def test_registry_retains_terminal_entry_with_unhedged_fill(fake_redis):
    registry = UniversalOrderRegistry(fake_redis)
    record = _entry_record(
        client_order_id="terminal-filled-unhedged",
        exchange_order_id="778",
        status="closed",
        filled_quantity=0.01,
        hedged_quantity=0.0,
    )
    await registry.register(record)

    active = await registry.active_records()

    assert record.local_order_id in active
    assert active[record.local_order_id].needs_lifecycle_reconciliation is True


@pytest.mark.asyncio
async def test_registry_records_survive_redis_flush_via_durable_store(fake_redis):
    """A flushed Redis re-seeds the registry from the durable rows."""
    class Durable:
        def __init__(self, rows):
            self.rows = rows

        async def fetch_open_order_records(self, limit: int = 500):
            return self.rows

    record = _entry_record()
    rows = [{
        "local_order_id": record.local_order_id,
        "client_order_id": record.client_order_id,
        "exchange_order_id": record.exchange_order_id,
        "pair_key": record.pair_key,
        "exchange_name": record.exchange,
        "market_type": record.market_type,
        "order_role": record.order_role,
        "symbol": record.symbol,
        "side": record.side,
        "order_type": record.order_type,
        "status": record.status,
        "requested_qty": record.original_quantity,
        "filled_qty": record.filled_quantity,
        "remaining_qty": record.remaining_quantity,
        "recovery_status": RecoveryStatus.MANAGED.value,
        "is_mock": True,
        "raw_payload": {
            "local_amount_spec": LOCAL_SPEC,
            "global_amount_spec": GLOBAL_SPEC,
            "recovery_context": ENTRY_CONTEXT,
        },
    }]
    registry = UniversalOrderRegistry(fake_redis, Durable(rows))

    active = await registry.active_records()

    assert record.local_order_id in active
    assert active[record.local_order_id].recovery_context["usdt_idr_rate"] == 16_000.0
    # Re-seeded so the venue sweep can match by exchange order id.
    assert (await registry.find_by_exchange_id("indodax", "501")) is not None

@pytest.mark.asyncio
async def test_registry_survives_redis_failure(fake_redis):
    """A Redis failure must not lose the durable write or raise into trading."""
    class BrokenRedis:
        async def set(self, *args, **kwargs):
            raise ConnectionError("redis down")

        async def hset(self, *args, **kwargs):
            raise ConnectionError("redis down")

    writes = []

    class Durable:
        def order_record(self, row, **kwargs):
            writes.append(row)

    registry = UniversalOrderRegistry(BrokenRedis(), Durable())

    record = await registry.register(_entry_record())

    assert record.local_order_id
    assert writes
    assert writes[0]["client_order_id"] == "btc-idr-entry-7"

@pytest.mark.asyncio
async def test_phantom_order_recorded_but_not_open_on_venue(fake_redis):
    """A record the venue no longer lists is flagged, not silently dropped."""
    client = MockExchangeClient()
    # The venue answers the single-order fetch as still open, but its open-order
    # list omits it: a genuine disagreement that must not be auto-resolved.
    client.orders["501"] = _venue_order()
    engine = await _build(fake_redis, client)
    await engine.order_registry.register(_entry_record())

    async def venue_has_no_open_orders(symbol=None, amount_spec=None):
        return []

    client.fetch_local_open_orders = venue_has_no_open_orders

    await engine._run_order_recovery()

    stored = await engine.order_registry.load(_entry_record().local_order_id)
    assert stored.recovery_status == RecoveryStatus.PHANTOM.value
    assert stored.local_order_id in await engine.order_registry.pending_recovery_ids()
    assert engine._entry_blocked is True

@pytest.mark.asyncio
async def test_sweep_links_crash_before_ack_order_to_position(fake_redis):
    """An order placed moments before a crash is linked through its market."""
    client = MockExchangeClient()
    client.orders["777"] = _venue_order(id="777", clientOrderId="", symbol="btc_idr")
    engine = await _build(fake_redis, client)
    await fake_redis.set(f"arb:active_pos:{PAIR_TAG}", json.dumps(_position().to_dict()))
    await engine._recover_active_positions()

    await engine._run_order_recovery()

    linked = await engine.order_registry.find_by_exchange_id("indodax", "777")
    assert linked is not None
    assert linked.pair_key == PAIR_TAG
    assert linked.exchange_order_id == "777"
    assert await engine.order_registry.orphans() == {}

@pytest.mark.asyncio
async def test_sweep_does_not_link_an_unrelated_symbol(fake_redis):
    """A symbol with no tracked position is an orphan, never a guessed link."""
    client = MockExchangeClient()
    client.orders["888"] = _venue_order(id="888", clientOrderId="", symbol="sol_idr")
    engine = await _build(fake_redis, client)
    await fake_redis.set(f"arb:active_pos:{PAIR_TAG}", json.dumps(_position().to_dict()))
    await engine._recover_active_positions()

    await engine._run_order_recovery()

    orphans = await engine.order_registry.orphans()
    assert len(orphans) == 1
    assert next(iter(orphans.values()))["exchange_order_id"] == "888"

@pytest.mark.asyncio
async def test_sweep_leaves_no_orphan_when_venue_is_empty(fake_redis):
    """A clean venue produces no orphan, no halt and no order traffic."""
    client = MockExchangeClient()
    engine = await _build(fake_redis, client)

    await engine._run_order_recovery()

    assert await engine.order_registry.orphans() == {}
    assert engine._recovery_scope_halts == {}
    assert engine._entry_blocked is False
    assert engine._recovery_pending_orders == {}

# ------------------------------------------------------------- end-to-end

@pytest.mark.asyncio
async def test_full_restart_cycle_keeps_order_and_places_nothing_new(fake_redis):
    """Place an entry, restart, and confirm the same order is still managed."""
    client = MockExchangeClient()
    engine = await _build(fake_redis, client)
    pair_tag = "indodax:btc_idr"
    now_ms = int(time.time() * 1000)
    await fake_redis.set(f"arb:signal:{pair_tag}", json.dumps(_signal_payload(now_ms)))

    await engine.handle_signal_notification(pair_tag)

    placed = [order for order in client.orders.values() if order.get("status") == "open"]
    assert len(placed) == 1
    venue_order_id = placed[0]["id"]

    # Restart: brand-new engine, same Redis and same exchange state.
    restarted = await _build(fake_redis, client)
    restarted.states.clear()
    restarted.pending_entry_orders.clear()

    await restarted._recover_pending_entry_orders()
    await restarted._run_order_recovery()

    managed = await restarted.order_registry.find_by_exchange_id("indodax", venue_order_id)
    assert managed is not None
    assert managed.order_role == OrderRole.ENTRY.value
    # Recovery must not place, replace or cancel anything.
    assert len([o for o in client.orders.values() if o.get("status") == "open"]) == 1
    assert client.cancelled_orders == []
    assert len(client.placed_buys) == 1

@pytest.mark.asyncio
async def test_entry_rejected_while_recovery_gate_is_up(fake_redis):
    """A blocked pair must refuse new entries while still managing positions."""
    client = MockExchangeClient()

    async def timeout(order_id, symbol):
        raise TimeoutError("exchange API timed out")

    client.fetch_local_order = timeout
    engine = await _build(fake_redis, client)
    await engine.order_registry.register(_entry_record())
    await engine._run_order_recovery()

    pair_tag = "indodax:btc_idr"
    now_ms = int(time.time() * 1000)
    await fake_redis.set(f"arb:signal:{pair_tag}", json.dumps(_signal_payload(now_ms)))
    before = len(client.placed_buys)

    await engine.handle_signal_notification(pair_tag)

    assert engine._venue_halted_reason(PAIR_TAG) != ""
    assert len(client.placed_buys) == before

@pytest.mark.asyncio
async def test_status_snapshot_exposes_recovery_state(fake_redis):
    """Operators can see readiness, pending orders and orphans from the status."""
    client = MockExchangeClient()
    client.orders["999"] = _venue_order(
        id="999", clientOrderId="unknown-order", symbol="eth_idr"
    )
    engine = await _build(fake_redis, client)

    await engine._run_order_recovery()
    snapshot = engine.status_snapshot()

    assert snapshot["recovery"]["ready"] is False
    assert snapshot["recovery"]["scope_halts"]
    assert len(snapshot["recovery"]["orphan_orders"]) == 1

@pytest.mark.asyncio
async def test_status_snapshot_reports_ready_after_clean_recovery(fake_redis):
    """A clean restart reports ready so the executor can trade again."""
    engine = await _build(fake_redis, MockExchangeClient())
    await engine._run_order_recovery()
    engine._recovery_complete = True

    snapshot = engine.status_snapshot()

    assert snapshot["recovery"]["ready"] is True
    assert snapshot["recovery"]["complete"] is True
    assert snapshot["recovery"]["orphan_orders"] == []


def _signal_payload(now_ms: int) -> dict:
    """Minimal scan payload for a real entry through the engine."""
    return {
        "pair_info": {
            "local_exchange": "indodax",
            "global_exchange": "binance",
            "local_symbol": "btc_idr",
            "global_symbol": "BTCUSDT",
            "base_asset": "BTC",
            "quote_asset": "IDR",
            "local_price_tick": 1.0,
            "local_lot_size": 0.00000001,
            "local_amount_spec": LOCAL_SPEC,
            "global_amount_spec": GLOBAL_SPEC,
        },
        "pricing_snapshot": {
            "local_best_bid": 999_000_000.0,
            "local_best_ask": 1_000_000_000.0,
            "global_best_bid_usdt": 64_990.0,
            "global_best_ask_usdt": 65_000.0,
            "usdt_idr_rate": 16_000.0,
            "timestamp_ms": now_ms,
        },
        "funding_metrics": {
            "current_funding_rate": 0.0003,
            "next_funding_time_ms": now_ms + 3_600_000,
            "minutes_to_next_funding": 60,
            "is_sniping_window": False,
        },
        "execution_directives": {
            "action": "PLACE_MAKER_BUY",
            "recommended_limit_buy_idr": 1_000_000_000.0,
            "entry_spread_pct": 0.25,
            "min_entry_spread_pct": 0.10,
            "base_target_exit_spread_pct": 0.30,
            "max_position_usdt": 100.0,
            "cancel_if_global_bid_drops_below_usdt": 60_000.0,
        },
    }

@pytest.mark.asyncio
async def test_recovery_gate_released_after_venue_recovers(fake_redis):
    """An unreachable venue blocks entries, but recovery can be retried later."""
    client = MockExchangeClient()
    failing = {"active": True}
    original_fetch = client.fetch_local_order
    original_sweep = client.fetch_local_open_orders

    async def flaky(order_id, symbol):
        if failing["active"]:
            raise TimeoutError("exchange API timed out")
        return await original_fetch(order_id, symbol)

    async def flaky_sweep(symbol=None, amount_spec=None):
        if failing["active"]:
            raise TimeoutError("open orders unavailable")
        return await original_sweep(symbol, amount_spec)

    client.fetch_local_order = flaky
    client.fetch_local_open_orders = flaky_sweep
    client.orders["501"] = _venue_order()
    engine = await _build(fake_redis, client)
    await engine.order_registry.register(_entry_record())

    await engine._run_order_recovery()
    assert engine._entry_blocked is True

    failing["active"] = False
    # The order is now known, but there is no restored position snapshot to
    # compare against the venue. Order resolution alone must not clear the halt.
    assert await engine.retry_pending_order_recovery() is False

    assert engine._entry_blocked is True
    assert PAIR_TAG in engine._recovery_scope_halts
    assert await engine.order_registry.pending_recovery_ids() == {}
    assert PAIR_TAG in engine.pending_entry_orders


@pytest.mark.asyncio
async def test_recovery_retry_clears_pair_failure_only_after_position_verification(fake_redis):
    """A resolved order and independently verified active exposure clear the pair halt."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order()
    engine = await _build(fake_redis, client)
    position = _position()
    engine.active_positions[PAIR_TAG] = position
    engine.states[PAIR_TAG] = PositionState.RECONCILIATION_REQUIRED
    engine._failure_reasons[PAIR_TAG] = {
        "reason": "ORDER_RECOVERY_UNVERIFIED",
        "message": "temporary venue outage",
        "detail": {},
        "timestamp_ms": int(time.time() * 1000),
    }
    engine._recovery_scope_halts[PAIR_TAG] = "order recovery: temporary venue outage"
    record = _entry_record()
    await engine.order_registry.register(record)
    await engine.order_registry.mark_pending_recovery(
        record.local_order_id, "temporary venue outage"
    )
    engine._recovered_order_records[record.local_order_id] = record

    async def verified_positions():
        return {PAIR_TAG}

    engine._verify_recovered_active_positions = verified_positions

    async def resolve_order(record):
        await engine.order_registry.clear_pending_recovery(record.local_order_id)
        return True

    engine._retry_one_pending_order = resolve_order

    assert await engine.retry_pending_order_recovery() is True
    assert engine.states[PAIR_TAG] == PositionState.HEDGED_ACTIVE
    assert PAIR_TAG not in engine._failure_reasons
    assert PAIR_TAG not in engine._recovery_scope_halts
    assert engine._entry_blocked is False
    assert await engine.order_registry.pending_recovery_ids() == {}

@pytest.mark.asyncio
async def test_entry_without_fx_context_stays_pending(fake_redis):
    """A filled entry with no persisted FX rate must not book a guessed basis."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order(filled=0.01, status="closed")
    engine = await _build(fake_redis, client)
    await engine.order_registry.register(_entry_record(recovery_context=None))

    await engine._run_order_recovery()

    assert client.global_short_sells == []
    assert PAIR_TAG not in engine.active_positions
    pending = await engine.order_registry.pending_recovery_ids()
    assert pending
    assert engine._entry_blocked is True
    assert engine.states[PAIR_TAG] == PositionState.RECONCILIATION_REQUIRED

@pytest.mark.asyncio
async def test_malformed_venue_payload_marks_unverified(fake_redis):
    """A non-dict order payload cannot be trusted and blocks entries."""
    client = MockExchangeClient()

    async def bad_payload(order_id, symbol):
        return "not-an-order"

    client.fetch_local_order = bad_payload
    engine = await _build(fake_redis, client)
    record = _entry_record()
    await engine.order_registry.register(record)

    await engine._run_order_recovery()

    stored = await engine.order_registry.load(record.local_order_id)
    assert stored.recovery_status == RecoveryStatus.UNVERIFIED.value
    assert record.local_order_id in await engine.order_registry.pending_recovery_ids()

@pytest.mark.asyncio
async def test_unknown_venue_status_marks_unverified(fake_redis):
    """An unrecognised status is ambiguous, so it is never auto-resolved."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order(status="pending_new")
    engine = await _build(fake_redis, client)
    record = _entry_record()
    await engine.order_registry.register(record)

    await engine._run_order_recovery()

    stored = await engine.order_registry.load(record.local_order_id)
    assert stored.recovery_status == RecoveryStatus.UNVERIFIED.value
    assert record.local_order_id in await engine.order_registry.pending_recovery_ids()

@pytest.mark.asyncio
async def test_legacy_pending_entry_record_is_migrated(fake_redis):
    """A pre-registry pending entry is migrated into the registry, not orphaned."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order()
    engine = await _build(fake_redis, client)
    legacy = {
        "order_id": "501",
        "symbol": "btc_idr",
        "global_symbol": "BTCUSDT",
        "local_exchange": "indodax",
        "global_exchange": "binance",
        "price": 1_000_000_000.0,
        "qty": 0.01,
        "filled": 0.0,
        "hedged_short_qty": 0.0,
        "placed_time": time.time(),
        "local_amount_spec": LOCAL_SPEC,
        "global_amount_spec": GLOBAL_SPEC,
        "usdt_idr_rate": 16_000.0,
        "spot_cost_usdt": 50.0,
        "futures_margin_usdt": 50.0,
    }
    await fake_redis.set(f"arb:pending_entry:{PAIR_TAG}", json.dumps(legacy))

    # initialize() loads pending entries before the registry/sweep pass.
    await engine._recover_pending_entry_orders()
    await engine._run_order_recovery()

    migrated = await engine.order_registry.find_by_exchange_id("indodax", "501")
    assert migrated is not None
    assert migrated.pair_key == PAIR_TAG
    assert await engine.order_registry.orphans() == {}
    assert PAIR_TAG in engine.pending_entry_orders

@pytest.mark.asyncio
async def test_terminal_exit_spot_is_reconciled_through_exit_lifecycle(fake_redis):
    """A filled spot SELL found at startup closes the short through the exit path."""
    client = MockExchangeClient()
    client.orders["601"] = _venue_order(
        id="601", clientOrderId="btc-idr-exit-11", side="sell",
        price=1_002_000_000.0, filled=0.01, status="closed",
    )
    engine = await _build(fake_redis, client)
    await fake_redis.set(f"arb:active_pos:{PAIR_TAG}", json.dumps(_position().to_dict()))
    await engine._recover_active_positions()
    await engine.order_registry.register(
        OrderRecord(
            local_order_id=OrderRecord.local_id_for("indodax", "btc-idr-exit-11", "601"),
            client_order_id="btc-idr-exit-11",
            exchange_order_id="601",
            pair_key=PAIR_TAG,
            exchange="indodax",
            market_type="spot",
            symbol="btc_idr",
            side="sell",
            order_role=OrderRole.EXIT_SPOT.value,
            price=1_002_000_000.0,
            original_quantity=0.01,
            local_amount_spec=LOCAL_SPEC,
        )
    )

    await engine._run_order_recovery()

    assert client.global_close_buys, "the short must be closed, not left open"
    assert client.global_close_buys[0]["amount"] == pytest.approx(0.01)

@pytest.mark.asyncio
async def test_orphan_can_be_attached_to_pair_manually(fake_redis):
    """Operator attachment links the order to a position instead of dropping it."""
    client = MockExchangeClient()
    client.orders["999"] = _venue_order(
        id="999", clientOrderId="unknown-order", symbol="eth_idr"
    )
    engine = await _build(fake_redis, client)
    await engine._run_order_recovery()
    orphan_id = next(iter(await engine.order_registry.orphans()))

    # The order must be terminal and zero-fill before an operator can attach it.
    client.orders["999"]["status"] = "canceled"
    assert await engine.resolve_orphan_order(orphan_id, pair_tag="indodax:eth_idr") is True

    attached = await engine.order_registry.find_by_exchange_id("indodax", "999")
    assert attached is not None
    assert attached.pair_key == "indodax:eth_idr"

def test_symbol_parts_handles_venue_formats():
    """Only known symbol formats are split; nothing is segmented by guess."""
    from executor.order_recovery import OrderRecoveryMixin

    parts = OrderRecoveryMixin._symbol_parts
    assert parts("btc_idr") == ("BTC", "IDR")
    assert parts("BTC/USDT") == ("BTC", "USDT")
    assert parts("BTCUSDT") == ("BTC", "USDT")
    assert parts("BTCUSDT:USDT") == ("BTC", "USDT")
    assert parts("") == ("", "")

@pytest.mark.asyncio
async def test_registry_orphan_registration_and_lookup(fake_redis):
    """Orphans are recorded with their scope and can be listed back."""
    registry = UniversalOrderRegistry(fake_redis)
    orphan_id = await registry.register_orphan(
        {"id": "42", "clientOrderId": "ext-42", "symbol": "eth_idr", "amount": 1.0},
        "indodax:eth_idr",
        "no matching position",
        exchange="indodax",
        symbol="eth_idr",
    )

    stored = await registry.orphans()

    assert orphan_id in stored
    assert stored[orphan_id]["scope"] == "indodax:eth_idr"
    assert stored[orphan_id]["exchange"] == "indodax"
    assert stored[orphan_id]["exchange_order_id"] == "42"

@pytest.mark.asyncio
async def test_registry_marks_and_clears_pending_recovery(fake_redis):
    """Pending markers are what keep unverified orders visible across restarts."""
    registry = UniversalOrderRegistry(fake_redis)
    record = await registry.register(_entry_record())

    await registry.mark_pending_recovery(record.local_order_id, "venue timeout")
    assert await registry.pending_recovery_ids() == {
        record.local_order_id: "venue timeout"
    }

    await registry.clear_pending_recovery(record.local_order_id)
    assert await registry.pending_recovery_ids() == {}

@pytest.mark.asyncio
async def test_registry_merge_never_moves_state_backwards(fake_redis):
    """A stale re-registration cannot un-hedge or reopen a finished order."""
    registry = UniversalOrderRegistry(fake_redis)
    record = await registry.register(
        _entry_record(
            filled_quantity=0.01, hedged_quantity=0.01, status="closed", remaining_quantity=0.0
        )
    )

    stale = OrderRecord(**{
        **record.to_dict(),
        "status": "open",
        "filled_quantity": 0.0,
        "hedged_quantity": 0.0,
    })
    merged = await registry.register(stale)

    assert merged.status == "closed"
    assert merged.filled_quantity == pytest.approx(0.01)
    assert merged.hedged_quantity == pytest.approx(0.01)


# ----------------------------------------------------- durable cache reconciliation

@pytest.mark.asyncio
async def test_registry_merges_partial_redis_cache_with_supabase_rows(fake_redis):
    """A non-empty Redis cache must not hide records missing from Redis."""
    engine = await _build(fake_redis, MockExchangeClient())
    cached = _entry_record(hedged_quantity=0.002)
    missing = _entry_record(
        client_order_id="btc-idr-entry-8",
        exchange_order_id="502",
    )
    await engine.order_registry.register(cached)

    def durable_row(record, hedged_quantity):
        return {
            "local_order_id": record.local_order_id,
            "client_order_id": record.client_order_id,
            "exchange_order_id": record.exchange_order_id,
            "pair_key": record.pair_key,
            "position_key": record.position_id,
            "exchange_name": record.exchange,
            "market_type": record.market_type,
            "order_role": record.order_role,
            "symbol": record.symbol,
            "side": record.side,
            "order_type": record.order_type,
            "status": record.status,
            "requested_qty": record.original_quantity,
            "filled_qty": record.filled_quantity,
            "remaining_qty": record.remaining_quantity,
            "limit_price": record.price,
            "reduce_only": False,
            "recovery_status": RecoveryStatus.MANAGED.value,
            "is_mock": True,
            "raw_payload": {
                "local_amount_spec": LOCAL_SPEC,
                "global_amount_spec": GLOBAL_SPEC,
                "recovery_context": ENTRY_CONTEXT,
                "hedged_quantity": hedged_quantity,
            },
        }

    async def durable_rows(limit=500):
        return [
            durable_row(cached, 0.006),
            durable_row(missing, 0.0),
        ]

    engine.supabase.fetch_open_order_records = durable_rows
    records = await engine.order_registry.active_records()

    assert set(records) == {cached.local_order_id, missing.local_order_id}
    assert records[cached.local_order_id].hedged_quantity == pytest.approx(0.006)
    assert records[missing.local_order_id].pair_key == PAIR_TAG


@pytest.mark.asyncio
async def test_hedge_watermark_is_persisted_on_originating_spot_order(fake_redis):
    """The spot entry record, not just its futures child, stores hedge progress."""
    engine = await _build(fake_redis, MockExchangeClient())
    record = _entry_record()
    await engine.order_registry.register(record)
    order_info = {
        "order_id": record.exchange_order_id,
        "client_order_id": record.client_order_id,
        "local_exchange": record.exchange,
        "hedged_short_qty": 0.006,
    }

    await engine._persist_entry_hedge_watermark(PAIR_TAG, order_info, 0.006)

    stored = await engine.order_registry.load(record.local_order_id)
    assert stored.hedged_quantity == pytest.approx(0.006)
    pending = json.loads(await fake_redis.get("arb:pending_entry:" + PAIR_TAG))
    assert pending["hedged_short_qty"] == pytest.approx(0.006)


def test_catalogue_match_refuses_multiple_strategies_on_same_spot_market():
    """A shared spot symbol cannot identify which distinct futures pair owns an order."""
    engine = _engine(None, MockExchangeClient())
    engine.active_positions["indodax:btc_idr__binance:btc_usdt"] = _position(
        global_exchange="binance"
    )
    engine.active_positions["indodax:btc_idr__okx:btc_usdt"] = _position(
        global_exchange="okx"
    )

    assert engine._match_position_by_catalogue("indodax", "btc_idr") == ""


@pytest.mark.asyncio
async def test_durable_registry_read_failure_keeps_global_entry_gate(fake_redis):
    """A Supabase read outage cannot be mistaken for an empty durable registry."""
    engine = await _build(fake_redis, MockExchangeClient())

    async def unavailable(limit=500):
        raise RuntimeError("database unavailable")

    engine.supabase.fetch_open_order_records = unavailable
    await engine._run_order_recovery()

    assert "*" in engine._recovery_scope_halts
    assert engine._venue_halted_reason(PAIR_TAG)
    assert engine._entry_blocked is True


@pytest.mark.asyncio
async def test_order_intent_is_registered_before_venue_ack(fake_redis):
    """A client id and pair context survive a crash before exchange acknowledgement."""
    engine = await _build(fake_redis, MockExchangeClient())
    client_order_id = "btc-idr-entry-intent-9"

    intent = await engine._register_order_intent(
        PAIR_TAG,
        client_order_id,
        exchange="indodax",
        market_type="spot",
        symbol="btc_idr",
        role=OrderRole.ENTRY.value,
        side="buy",
        order_type="limit",
        price=1_000_000_000.0,
        quantity=0.01,
        local_amount_spec=LOCAL_SPEC,
        global_amount_spec=GLOBAL_SPEC,
        recovery_context=ENTRY_CONTEXT,
    )

    stored = await engine.order_registry.find_by_client_id("indodax", client_order_id)
    assert stored is not None
    assert stored.local_order_id == intent.local_order_id
    assert stored.status == "submitting"
    assert stored.pair_key == PAIR_TAG
    assert stored.recovery_context["usdt_idr_rate"] == 16_000.0


@pytest.mark.asyncio
async def test_crash_after_exchange_acceptance_before_ack_is_adopted_by_client_id(fake_redis):
    """The pre-submit intent binds an open order even when no exchange id was saved."""
    client = MockExchangeClient()
    client_order_id = "btc-idr-entry-crash-10"
    client.orders["510"] = _venue_order(
        id="510", clientOrderId=client_order_id
    )
    engine = await _build(fake_redis, client)
    await engine._register_order_intent(
        PAIR_TAG,
        client_order_id,
        exchange="indodax",
        market_type="spot",
        symbol="btc_idr",
        role=OrderRole.ENTRY.value,
        side="buy",
        order_type="limit",
        price=1_000_000_000.0,
        quantity=0.01,
        local_amount_spec=LOCAL_SPEC,
        global_amount_spec=GLOBAL_SPEC,
        recovery_context=ENTRY_CONTEXT,
    )

    await engine._run_order_recovery()

    adopted = await engine.order_registry.find_by_exchange_id("indodax", "510")
    assert adopted is not None
    assert adopted.client_order_id == client_order_id
    assert adopted.pair_key == PAIR_TAG
    assert PAIR_TAG in engine.pending_entry_orders
    assert engine.pending_entry_orders[PAIR_TAG]["usdt_idr_rate"] == 16_000.0
    assert await engine.order_registry.pending_recovery_ids() == {}


@pytest.mark.asyncio
async def test_reconciliation_required_entry_cannot_submit_duplicate_hedge(fake_redis):
    """An unresolved hedge intent gates the pending-entry monitor from hedging again."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order(filled=0.01, status="closed")
    engine = await _build(fake_redis, client)
    order_info = {
        "order_id": "501",
        "client_order_id": "btc-idr-entry-7",
        "symbol": "btc_idr",
        "global_symbol": "BTCUSDT",
        "local_exchange": "indodax",
        "global_exchange": "binance",
        "qty": 0.01,
        "filled": 0.0,
        "hedged_short_qty": 0.0,
        "price": 1_000_000_000.0,
        "usdt_idr_rate": 16_000.0,
    }
    engine.pending_entry_orders[PAIR_TAG] = order_info
    engine.states[PAIR_TAG] = PositionState.RECONCILIATION_REQUIRED
    engine._recovery_scope_halts[PAIR_TAG] = "unresolved hedge order"

    await engine._process_pending_entry_bound(PAIR_TAG, order_info)

    assert client.global_short_sells == []

@pytest.mark.asyncio
async def test_unacknowledged_spot_intent_is_recovered_by_client_id(fake_redis):
    """A crash after venue acceptance but before the exchange id is saved is recoverable."""
    client = MockExchangeClient()
    venue_order = _venue_order(
        id="901", clientOrderId="btc-idr-entry-ack-1", filled=0.004,
        status="open",
    )
    client.orders["901"] = dict(venue_order)
    lookups = []

    async def fetch_local_order_by_client_id(client_order_id, symbol, amount_spec=None):
        lookups.append((client_order_id, symbol))
        assert client_order_id == "btc-idr-entry-ack-1"
        return dict(venue_order)

    client.fetch_local_order_by_client_id = fetch_local_order_by_client_id
    engine = await _build(fake_redis, client)
    intent = _entry_record(
        client_order_id="btc-idr-entry-ack-1",
        exchange_order_id="",
        status="submitting",
        filled_quantity=0.0,
    )
    await engine.order_registry.register(intent)

    await engine._run_order_recovery()

    recovered = await engine.order_registry.find_by_client_id(
        "indodax", "btc-idr-entry-ack-1"
    )
    assert lookups == [("btc-idr-entry-ack-1", "btc_idr")]
    assert recovered.exchange_order_id == "901"
    assert recovered.filled_quantity == pytest.approx(0.004)
    assert engine.pending_entry_orders[PAIR_TAG]["order_id"] == "901"
    assert await engine.order_registry.pending_recovery_ids() == {}


@pytest.mark.asyncio
async def test_unresolved_client_id_intent_stays_pending_and_entry_halted(fake_redis):
    """An inconclusive lookup must never trigger a second exchange submission."""
    client = MockExchangeClient()
    submissions_before = client.order_counter
    lookups = []

    async def missing_order(client_order_id, symbol, amount_spec=None):
        lookups.append(client_order_id)
        return None

    client.fetch_local_order_by_client_id = missing_order
    engine = await _build(fake_redis, client)
    intent = _entry_record(
        client_order_id="btc-idr-entry-ack-2",
        exchange_order_id="",
        status="submitting",
    )
    await engine.order_registry.register(intent)

    await engine._run_order_recovery()

    pending = await engine.order_registry.pending_recovery_ids()
    assert lookups == ["btc-idr-entry-ack-2"]
    assert intent.local_order_id in pending
    assert engine._entry_blocked is True
    assert PAIR_TAG in engine._recovery_scope_halts
    assert client.order_counter == submissions_before

@pytest.mark.asyncio
async def test_venue_minted_client_id_is_adopted_instead_of_failing_closed(fake_redis):
    """A venue that echoes an id it minted must still resolve its own order.

    Tokocrypto rewrites an over-long, punctuated client id into a prefixed
    hash, so the id that comes back is not the one submitted. Exact-match
    recovery has no way to rederive it, and treating the mismatch as
    unverifiable strands the order in RECONCILIATION_REQUIRED forever.
    """
    from executor.exchange_common import CLIENT_ORDER_ID_ALIASES

    client = MockExchangeClient()
    logical_id = "tokocrypto-toko-ath-usdt-okx-ath-usdt-swap-entry-7"
    wire_id = "xTKT5PX2Fdddc776f055963b51entry7"
    venue_order = {
        "id": "903",
        "clientOrderId": wire_id,
        "symbol": "ATH/USDT",
        "side": "buy",
        "type": "limit",
        "amount": 0.5,
        "filled": 0.0,
        "remaining": 0.5,
        "price": 2500.0,
        "status": "open",
    }

    async def lookup_by_client_id(client_order_id, symbol, amount_spec=None):
        return dict(venue_order)

    client.fetch_local_order_by_client_id = lookup_by_client_id
    engine = await _build(fake_redis, client)
    intent = _entry_record(
        local_order_id=OrderRecord.local_id_for("tokocrypto", logical_id, ""),
        client_order_id=logical_id,
        exchange_order_id="",
        exchange="tokocrypto",
        symbol="ATH/USDT",
        status="submitting",
    )
    await engine.order_registry.register(intent)
    # The submit acknowledgement taught the process the venue's own spelling.
    CLIENT_ORDER_ID_ALIASES.remember(
        client, "tokocrypto", logical_id, wire_id
    )

    await engine._run_order_recovery()

    assert await engine.order_registry.pending_recovery_ids() == {}
    recovered = await engine.order_registry.find_by_client_id("tokocrypto", logical_id)
    assert recovered is not None
    assert recovered.exchange_order_id == "903"

@pytest.mark.asyncio
async def test_restart_adopts_order_by_persisted_venue_client_id(fake_redis):
    """The recorded venue spelling must outlive the process that learnt it.

    A restart has no in-memory alias, so exact-match recovery can only succeed
    if the acknowledged wire id was persisted with the order record.
    """
    client = MockExchangeClient()
    logical_id = "tokocrypto-toko-ath-usdt-okx-ath-usdt-swap-entry-7"
    wire_id = "xTKT5PX2Fdddc776f055963b51entry7"

    async def lookup_by_client_id(client_order_id, symbol, amount_spec=None):
        return {
            "id": "905",
            "clientOrderId": wire_id,
            "symbol": symbol,
            "side": "buy",
            "type": "limit",
            "amount": 0.5,
            "filled": 0.0,
            "remaining": 0.5,
            "price": 2500.0,
            "status": "open",
        }

    client.fetch_local_order_by_client_id = lookup_by_client_id
    engine = await _build(fake_redis, client)
    intent = _entry_record(
        local_order_id=OrderRecord.local_id_for("tokocrypto", logical_id, ""),
        client_order_id=logical_id,
        venue_client_order_id=wire_id,
        exchange_order_id="",
        exchange="tokocrypto",
        symbol="ATH/USDT",
        status="submitting",
    )
    await engine.order_registry.register(intent)

    await engine._run_order_recovery()

    assert await engine.order_registry.pending_recovery_ids() == {}
    recovered = await engine.order_registry.find_by_client_id("tokocrypto", logical_id)
    assert recovered is not None
    assert recovered.exchange_order_id == "905"

@pytest.mark.asyncio
async def test_unlearnt_foreign_client_id_still_fails_closed(fake_redis):
    """An id the process never submitted must never be adopted on its word."""
    client = MockExchangeClient()

    async def lookup_foreign(client_order_id, symbol, amount_spec=None):
        return {
            "id": "904",
            "clientOrderId": "some-other-bot-entry-1",
            "symbol": symbol,
            "side": "buy",
            "type": "limit",
            "amount": 0.5,
            "filled": 0.0,
            "remaining": 0.5,
            "status": "open",
        }

    client.fetch_local_order_by_client_id = lookup_foreign
    engine = await _build(fake_redis, client)
    intent = _entry_record(
        client_order_id="tokocrypto-toko-ath-usdt-okx-ath-usdt-swap-entry-8",
        exchange_order_id="",
        status="submitting",
    )
    await engine.order_registry.register(intent)

    await engine._run_order_recovery()

    pending = await engine.order_registry.pending_recovery_ids()
    assert intent.local_order_id in pending
    assert engine._entry_blocked is True

@pytest.mark.asyncio
async def test_futures_hedge_timeout_recovers_exact_order_by_client_id(fake_redis):
    """A lost market-order acknowledgement is resolved without a second submit."""
    client = MockExchangeClient()
    submit_calls = []
    lookup_calls = []

    async def submit_short(symbol, amount, **kwargs):
        submit_calls.append(kwargs["client_order_id"])
        raise TimeoutError("response lost after exchange accepted the hedge")

    async def lookup_short(client_order_id, symbol, amount_spec=None):
        lookup_calls.append(client_order_id)
        return {
            "id": "902",
            "clientOrderId": client_order_id,
            "symbol": symbol,
            "side": "sell",
            "type": "market",
            "amount": 0.01,
            "filled": 0.01,
            "remaining": 0.0,
            "average": 65_000.0,
            "status": "closed",
        }

    client.open_global_short_market = submit_short
    client.fetch_global_order_by_client_id = lookup_short
    engine = await _build(fake_redis, client)
    order_info = {
        "order_id": "501",
        "client_order_id": "btc-idr-entry-7",
        "local_exchange": "indodax",
        "global_exchange": "binance",
        "global_symbol": "BTCUSDT",
        "global_amount_spec": GLOBAL_SPEC,
    }

    hedge_id, _context, order, filled = await engine._submit_entry_hedge_order(
        PAIR_TAG, order_info, "BTCUSDT", 0.01, 65_000.0
    )

    assert len(submit_calls) == 1
    assert lookup_calls == [hedge_id]
    assert order["id"] == "902"
    assert filled == pytest.approx(0.01)
    assert order_info["pending_hedge_client_order_id"] == hedge_id


@pytest.mark.asyncio
async def test_unresolved_futures_acknowledgement_blocks_without_spot_rollback(fake_redis):
    """An inconclusive hedge lookup must not trigger a potentially unsafe spot sell."""
    client = MockExchangeClient()
    submit_calls = []
    rollback_calls = []

    async def submit_short(symbol, amount, **kwargs):
        submit_calls.append(kwargs["client_order_id"])
        raise TimeoutError("futures response lost")

    async def missing_short(client_order_id, symbol, amount_spec=None):
        return None

    async def no_slippage_check(*_args, **_kwargs):
        return None

    async def rollback(*_args, **_kwargs):
        rollback_calls.append(True)

    client.open_global_short_market = submit_short
    client.fetch_global_order_by_client_id = missing_short

    async def unavailable_positions(symbol):
        raise RuntimeError("position endpoint unavailable")

    client.fetch_positions = unavailable_positions
    engine = await _build(fake_redis, client)
    engine._assert_hedge_slippage_within_limit = no_slippage_check
    engine._rollback_hedge_failure = rollback
    order_info = {
        "order_id": "501",
        "client_order_id": "btc-idr-entry-7",
        "local_exchange": "indodax",
        "global_exchange": "binance",
        "global_symbol": "BTCUSDT",
        "global_amount_spec": GLOBAL_SPEC,
    }

    await engine._execute_entry_hedge(
        PAIR_TAG, order_info, 0.01, 1_000_000_000.0, 16_000.0
    )

    assert len(submit_calls) == 1
    assert rollback_calls == []
    assert engine._entry_blocked is True
    assert engine.states[PAIR_TAG] == PositionState.RECONCILIATION_REQUIRED
    assert await engine.order_registry.pending_recovery_ids()


@pytest.mark.asyncio
async def test_ambiguous_hedge_not_found_and_flat_position_blocks_rollback(fake_redis):
    """A single exact-client-ID NOT_FOUND plus a flat position is not proof of absence."""
    client = MockExchangeClient()
    submit_ids = []
    rollback_calls = []

    async def submit_short(symbol, amount, **kwargs):
        submit_ids.append(kwargs["client_order_id"])
        raise TimeoutError("lost response")

    async def no_order(client_order_id, symbol, amount_spec=None):
        return None

    async def no_slippage_check(*args, **kwargs):
        return None

    async def rollback(*args, **kwargs):
        rollback_calls.append(args[2])
        return None

    client.open_global_short_market = submit_short
    client.fetch_global_order_by_client_id = no_order
    engine = await _build(fake_redis, client)
    engine._assert_hedge_slippage_within_limit = no_slippage_check
    engine._rollback_hedge_failure = rollback

    await engine._execute_entry_hedge(
        PAIR_TAG,
        {
            "order_id": "501", "client_order_id": "spot-parent",
            "local_exchange": "indodax", "global_exchange": "binance",
            "global_symbol": "BTCUSDT", "symbol": "btc_idr",
            "global_amount_spec": GLOBAL_SPEC,
        },
        0.01, 1_000_000_000.0, 16_000.0,
    )

    assert len(submit_ids) == 1
    assert rollback_calls == []
    assert engine._entry_blocked is True
    assert engine.states[PAIR_TAG] == PositionState.RECONCILIATION_REQUIRED
    assert await engine.order_registry.pending_recovery_ids()


@pytest.mark.asyncio
async def test_ambiguous_hedge_found_partial_fill_never_rolls_back(fake_redis):
    """A terminal partial hedge is exposure even if the position endpoint says flat."""
    client = MockExchangeClient()
    rollback_calls = []

    async def submit_short(symbol, amount, **kwargs):
        raise TimeoutError("lost response")

    async def partial_order(client_order_id, symbol, amount_spec=None):
        return {
            "id": "hedge-partial-1", "client_order_id": client_order_id,
            "symbol": symbol, "status": "canceled", "filled": 0.004,
        }

    async def no_slippage_check(*args, **kwargs):
        return None

    async def rollback(*args, **kwargs):
        rollback_calls.append(True)

    client.open_global_short_market = submit_short
    client.fetch_global_order_by_client_id = partial_order
    engine = await _build(fake_redis, client)
    engine._assert_hedge_slippage_within_limit = no_slippage_check
    engine._rollback_hedge_failure = rollback
    await engine._execute_entry_hedge(
        PAIR_TAG,
        {
            "order_id": "501", "client_order_id": "spot-parent",
            "local_exchange": "indodax", "global_exchange": "binance",
            "global_symbol": "BTCUSDT", "symbol": "btc_idr",
            "global_amount_spec": GLOBAL_SPEC,
        },
        0.01, 1_000_000_000.0, 16_000.0,
    )

    assert rollback_calls == []
    assert engine.states[PAIR_TAG] == PositionState.RECONCILIATION_REQUIRED


@pytest.mark.asyncio
async def test_ambiguous_hedge_open_zero_fill_order_never_rolls_back(fake_redis):
    """A resting zero-fill order can still fill after the position snapshot."""
    client = MockExchangeClient()
    rollback_calls = []

    async def submit_short(symbol, amount, **kwargs):
        raise TimeoutError("lost response")

    async def open_order(client_order_id, symbol, amount_spec=None):
        return {
            "id": "hedge-open-1", "client_order_id": client_order_id,
            "symbol": symbol, "status": "open", "filled": 0.0,
        }

    async def no_slippage_check(*args, **kwargs):
        return None

    async def rollback(*args, **kwargs):
        rollback_calls.append(True)

    client.open_global_short_market = submit_short
    client.fetch_global_order_by_client_id = open_order
    engine = await _build(fake_redis, client)
    engine._assert_hedge_slippage_within_limit = no_slippage_check
    engine._rollback_hedge_failure = rollback
    await engine._execute_entry_hedge(
        PAIR_TAG,
        {
            "order_id": "501", "client_order_id": "spot-parent",
            "local_exchange": "indodax", "global_exchange": "binance",
            "global_symbol": "BTCUSDT", "symbol": "btc_idr",
            "global_amount_spec": GLOBAL_SPEC,
        },
        0.01, 1_000_000_000.0, 16_000.0,
    )

    assert rollback_calls == []
    assert engine.states[PAIR_TAG] == PositionState.RECONCILIATION_REQUIRED


@pytest.mark.asyncio
async def test_ambiguous_hedge_opposite_positions_do_not_net_to_flat(engine):
    """Long and short legs on one contract remain gross exposure, not a flat book."""
    class OppositePositionClient(MockExchangeClient):
        async def fetch_positions(self, symbol):
            return [
                {"symbol": symbol, "contracts": 0.01, "contractSize": 1, "side": "short"},
                {"symbol": symbol, "contracts": 0.01, "contractSize": 1, "side": "long"},
            ]

    engine.client = OppositePositionClient()
    assert await engine._hedge_may_be_open(
        PAIR_TAG, "BTCUSDT", RuntimeError("ambiguous submit")
    ) is True



@pytest.mark.asyncio
async def test_order_registry_reregister_is_idempotent_across_instances(fake_redis):
    """A stale executor cannot move durable fill/hedge watermarks backwards."""
    first = UniversalOrderRegistry(fake_redis)
    record = _entry_record(
        filled_quantity=0.006,
        hedged_quantity=0.005,
        status="open",
    )
    await first.register(record)

    second = UniversalOrderRegistry(fake_redis)
    stale = _entry_record(
        filled_quantity=0.002,
        hedged_quantity=0.001,
        status="open",
    )
    await second.register(stale)
    recovered = await second.load(record.local_order_id)

    assert recovered is not None
    assert recovered.filled_quantity == pytest.approx(0.006)
    assert recovered.hedged_quantity == pytest.approx(0.005)
    assert recovered.remaining_quantity == pytest.approx(0.004)
    assert await fake_redis.hgetall("arb:order_recovery_idx") == {
        record.local_order_id: "1"
    }


@pytest.mark.asyncio
async def test_pending_recovery_read_failure_is_not_reported_as_empty(fake_redis):
    registry = UniversalOrderRegistry(fake_redis)

    async def unavailable(_key):
        raise RuntimeError("simulated Redis outage")

    fake_redis.hgetall = unavailable
    with pytest.raises(RuntimeError, match="simulated Redis outage"):
        await registry.pending_recovery_ids()


@pytest.mark.asyncio
async def test_dangling_orphan_index_is_not_reported_as_clean(fake_redis):
    registry = UniversalOrderRegistry(fake_redis)
    await fake_redis.hset("arb:orphan_idx", "missing-orphan", "indodax:btc_idr")

    with pytest.raises(RuntimeError, match="missing record"):
        await registry.orphans()

@pytest.mark.asyncio
async def test_recovery_looks_up_a_record_on_the_venue_that_owns_it(fake_redis):
    """A tokocrypto record must not be searched on the configured indodax client.

    The scanner tags non-Indodax spot markets ("toko:ATH_USDT"). Looking that
    symbol up on the indodax client returned -1121 Invalid symbol and pinned the
    order as ORDER_RECOVERY_UNVERIFIED even though the venue never held it.
    """
    asked = {}

    class RecordingClient(MockExchangeClient):
        async def fetch_local_order_by_client_id(self, client_order_id, symbol, amount_spec=None):
            asked["symbol"] = symbol
            asked["client_order_id"] = client_order_id
            return None

    owner = RecordingClient()
    engine = _engine(fake_redis, client=owner)

    def _client_for_exchange(exchange, market=None):
        return owner if str(exchange).lower() == "tokocrypto" else None

    engine._client_for_exchange = _client_for_exchange
    record = _entry_record(
        exchange="tokocrypto",
        symbol="toko:ATH_USDT",
        client_order_id="tokocrypto-6aff40ba-entry-794411778",
    )

    result = await engine._fetch_order_by_client_id(record)

    assert result is None
    assert asked["symbol"] == "toko:ATH_USDT"
    assert asked["client_order_id"] == "tokocrypto-6aff40ba-entry-794411778"


@pytest.mark.asyncio
async def test_recovery_never_falls_back_to_default_client_for_unbound_venue(fake_redis):
    base = MockExchangeClient()
    base.fetch_local_order_by_client_id = AsyncMock()
    base.fetch_global_order_by_client_id = AsyncMock()
    base.fetch_local_order = AsyncMock()
    base.fetch_global_order = AsyncMock()
    engine = _engine(fake_redis, client=base, mock_mode=False)
    engine._client_for_exchange = lambda exchange, market=None: None

    for market_type in ("spot", "perpetual"):
        record = _entry_record(
            exchange="mexc", market_type=market_type,
            symbol="BTC/USDT:USDT" if market_type == "perpetual" else "BTC/USDT",
            client_order_id=f"unbound-{market_type}-client-id",
            exchange_order_id="",
        )
        with pytest.raises(RuntimeError, match="refusing recovery lookup on the default pair client"):
            await engine._fetch_order_by_client_id(record)
        with pytest.raises(RuntimeError, match="refusing recovery lookup on the default pair client"):
            await engine._fetch_order_by_role(record, "venue-order-1", record.symbol)

    base.fetch_local_order_by_client_id.assert_not_awaited()
    base.fetch_global_order_by_client_id.assert_not_awaited()
    base.fetch_local_order.assert_not_awaited()
    base.fetch_global_order.assert_not_awaited()


@pytest.mark.asyncio
async def test_terminal_unhedged_entry_is_not_retired_by_recovery(fake_redis):
    engine = await _build(fake_redis, MockExchangeClient())
    record = _entry_record(
        client_order_id="terminal-manual-unhedged",
        exchange_order_id="779",
        status="closed",
        filled_quantity=0.01,
        hedged_quantity=0.0,
        lifecycle_state="MANUAL_REQUIRED",
        recovery_status="UNVERIFIED",
    )
    await engine.order_registry.register(record)
    await engine.order_registry.mark_pending_recovery(
        record.local_order_id, "terminal fill still requires hedge reconciliation"
    )

    await engine._reconcile_registered_order(record, "indodax", "btc_idr")

    assert record.local_order_id in await engine.order_registry.active_records()
    assert record.local_order_id in await engine.order_registry.pending_recovery_ids()
    assert PAIR_TAG in engine._recovery_scope_halts


@pytest.mark.asyncio
async def test_venue_resolver_binds_configured_venue_without_a_registered_pair(fake_redis):
    """A tokocrypto record must never be verified on the configured indodax leg.

    The pair registry only holds pairs bound in this process; a spot order
    restored from the durable registry at startup names its own venue, which is
    configured but unbound. Resolving it via ``balance_exchanges`` is what keeps
    the lookup off the base (indodax) client and its -1121 invalid symbol.
    """
    from executor.exchange_client import ExchangeClient

    engine = _engine(fake_redis, mock_mode=False)

    toko, okx = object(), object()
    engine._base_client = ExchangeClient(
        object(),
        object(),
        {
            "tokocrypto": {"market": "spot", "client": toko},
            "okx": {"market": "futures", "client": okx},
            "indodax": {"market": "spot", "client": None, "error": "unbound"},
        },
    )

    resolved = engine._client_for_exchange("tokocrypto")

    assert resolved is not None
    assert resolved.local is toko
    # An unconfigured venue resolves to nothing rather than to the base client.
    assert engine._client_for_exchange("bitmart") is None


@pytest.mark.asyncio
async def test_recovery_resolves_mexc_spot_and_futures_clients_separately(fake_redis):
    from executor.exchange_client import ExchangeClient

    engine = _engine(fake_redis, mock_mode=False)
    default_spot, default_futures = object(), object()
    mexc_spot, mexc_futures = object(), object()
    engine._base_client = ExchangeClient(default_spot, default_futures, {
        "tokocrypto": {"market": "spot", "client": default_spot},
        "okx": {"market": "futures", "client": default_futures},
        "mexc": {"market": "futures", "client": mexc_futures},
        "mexc:futures": {"market": "futures", "client": mexc_futures},
        "mexc:spot": {"market": "spot", "client": mexc_spot},
    })

    spot_owner = engine._client_for_exchange("mexc", "spot")
    futures_owner = engine._client_for_exchange("mexc", "futures")

    assert spot_owner is not None and spot_owner.local is mexc_spot
    assert futures_owner is not None and futures_owner.global_fut is mexc_futures


@pytest.mark.asyncio
async def test_tokocrypto_record_lookup_never_touches_the_indodax_leg(fake_redis):
    """The exact production failure: the order is read from tokocrypto, not indodax.

    A restored spot record names tokocrypto while the configured base pair is
    indodax/okx. Resolving through the pair registry alone fell back to the base
    client, so indodax answered "-1121 Invalid symbol" for a Tokocrypto market and
    the order was reported unverifiable.
    """
    from executor.exchange_client import ExchangeClient

    engine = _engine(fake_redis, mock_mode=False)

    seen = []

    class Venue:
        def __init__(self, name):
            self.id = name
            self.options = {}
            self.markets = {
                "ATH/USDT": {"id": "ATHUSDT", "symbol": "ATH/USDT", "spot": True},
            }

        async def fetch_order(self, order_id, symbol, *params):
            seen.append(self.id)
            return {"id": order_id, "symbol": symbol, "amount": 1.0, "filled": 1.0}

    toko, okx = Venue("tokocrypto"), Venue("okx")
    engine._base_client = ExchangeClient(
        Venue("indodax"),
        okx,
        {
            "tokocrypto": {"market": "spot", "client": toko},
            "okx": {"market": "futures", "client": okx},
        },
    )

    record = _entry_record(
        local_order_id="tokocrypto-6aff40ba-entry-794411778",
        exchange="tokocrypto",
        symbol="toko:ATH_USDT",
        client_order_id="tokocrypto-6aff40ba-entry-794411778",
        exchange_order_id="",
    )
    order = await engine._fetch_order_by_role(record, "795", "toko:ATH_USDT")

    assert order is not None
    assert seen == ["tokocrypto"], f"lookup hit {seen}, not the owning venue"
    # The scanner venue tag must never reach the wire.
    assert order["symbol"] == "ATH/USDT"


@pytest.mark.asyncio
async def test_durable_registry_restores_tokocrypto_wire_id_and_amount_specs(fake_redis):
    """Supabase restart recovery must retain venue aliases and execution rules."""
    class DurableReader:
        enabled = True

        async def fetch_open_order_records(self):
            return [{
                "local_order_id": OrderRecord.local_id_for(
                    "tokocrypto", "toko-ath-entry-1", ""
                ),
                "client_order_id": "toko-ath-entry-1",
                "venue_client_order_id": "a1b2c3d4entry7",
                "exchange_order_id": "toko-77",
                "pair_key": "tokocrypto:ath_usdt__binance:ath_usdt",
                "position_key": "position:tokocrypto:ath_usdt__binance:ath_usdt",
                "exchange_name": "tokocrypto",
                "market_type": "spot",
                "order_role": "ENTRY",
                "symbol": "ATH/USDT",
                "side": "buy",
                "order_type": "limit",
                "status": "open",
                "requested_qty": 12.0,
                "filled_qty": 0.0,
                "remaining_qty": 12.0,
                "recovery_status": "ADOPTED",
                "is_mock": False,
                "raw_payload": json.dumps({
                    "local_amount_spec": LOCAL_SPEC,
                    "global_amount_spec": GLOBAL_SPEC,
                    "recovery_context": ENTRY_CONTEXT,
                    "hedged_quantity": 0.0,
                }),
            }]

    registry = UniversalOrderRegistry(fake_redis, DurableReader())
    restored = await registry._durable_active_records()
    record = next(iter(restored.values()))

    assert record.venue_client_order_id == "a1b2c3d4entry7"
    assert record.local_amount_spec == LOCAL_SPEC
    assert record.global_amount_spec == GLOBAL_SPEC
    assert record.recovery_context == ENTRY_CONTEXT


def test_local_spot_limit_price_uses_the_market_quote_asset(fake_redis):
    from types import SimpleNamespace

    engine = _engine(fake_redis)
    snapshot = SimpleNamespace(usdt_idr_rate=16_000.0)

    assert engine._local_order_limit_price(
        SimpleNamespace(quote_asset="IDR"), snapshot, 16_000_000.0
    ) == pytest.approx(16_000_000.0)
    assert engine._local_order_limit_price(
        SimpleNamespace(quote_asset="USDT"), snapshot, 16_000_000.0
    ) == pytest.approx(1_000.0)
    assert engine._local_order_limit_price(
        SimpleNamespace(quote_asset="USDC"), snapshot, 16_000_000.0
    ) == pytest.approx(1_000.0)

    with pytest.raises(ValueError, match="USDT/IDR rate"):
        engine._local_order_limit_price(
            SimpleNamespace(quote_asset="USDT"),
            SimpleNamespace(usdt_idr_rate=0.0),
            16_000_000.0,
        )
    with pytest.raises(ValueError, match="unsupported local spot quote asset"):
        engine._local_order_limit_price(
            SimpleNamespace(quote_asset="BTC"), snapshot, 16_000_000.0
        )


@pytest.mark.asyncio
async def test_hedge_may_be_open_respects_expected_short_qty(engine):
    """Already-hedged exposure matching expected_short_qty is not flagged as unexpected."""
    class ExistingPositionClient(MockExchangeClient):
        async def fetch_positions(self, symbol):
            return [
                {"symbol": symbol, "contracts": 11.6, "contractSize": 10.0, "side": "short"},
            ]

    engine.client = ExistingPositionClient()
    # Gross exposure 116.0 with expected_short_qty=116.0 -> not ambiguous
    assert await engine._hedge_may_be_open(
        PAIR_TAG, "BEAT-USDT-SWAP", RuntimeError("hedge failed"), expected_short_qty=116.0
    ) is False

    # Gross exposure 116.0 with expected_short_qty=0.0 -> ambiguous (unexpected exposure)
    assert await engine._hedge_may_be_open(
        PAIR_TAG, "BEAT-USDT-SWAP", RuntimeError("hedge failed"), expected_short_qty=0.0
    ) is True


@pytest.mark.asyncio
async def test_finalize_adopted_terminal_preserves_unreconciled_entry(fake_redis):
    """Entry record is not retired if _finalize_terminal_entry returns False."""
    engine = _engine(fake_redis)
    record = _entry_record(
        local_order_id="indodax-test-entry",
        exchange="indodax",
        symbol="indodax:beatidr",
        order_role=OrderRole.ENTRY.value,
        status="closed",
    )
    await engine.order_registry.register(record)

    # Force _finalize_terminal_entry to fail
    engine._finalize_terminal_entry = lambda *args, **kwargs: asyncio.sleep(0, result=False)

    success = await engine._finalize_adopted_terminal(
        record, {"status": "closed", "filled": 181.0}, PAIR_TAG, AmountSpec("BASE", 1.0, 1.0, 1.0)
    )
    assert success is False

    # Record must still be in recovery index (not retired)
    assert await fake_redis.hexists("arb:order_recovery_idx", "indodax-test-entry")


@pytest.mark.asyncio
async def test_recovery_catalogues_cover_every_configured_venue(fake_redis):
    """Startup sweep includes additional authenticated CEX, not only default pair."""
    client = MockExchangeClient()
    client.balance_exchanges = {
        "indodax": {"market": "spot", "client": object()},
        "tokocrypto": {"market": "spot", "client": object()},
        "okx": {"market": "futures", "client": object()},
        "mexc": {"market": "futures", "client": None},
    }
    engine = _engine(fake_redis, client=client, mock_mode=False)
    available = {"indodax", "tokocrypto", "okx"}
    engine._client_for_exchange = lambda exchange, market=None: client if exchange in available else None

    catalogues = engine._recovery_symbol_catalogues()

    assert {(item["exchange"], item["market"]) for item in catalogues} == {
        ("indodax", "spot"),
        ("tokocrypto", "spot"),
        ("okx", "futures"),
    }
    assert all(item["pair_tag"] == "" for item in catalogues)


@pytest.mark.asyncio
async def test_rollback_retires_definitively_rejected_intent(fake_redis, monkeypatch):
    client = MockExchangeClient()
    engine = _engine(fake_redis, client=client, mock_mode=True)

    async def reject_sell(*args, **kwargs):
        raise RuntimeError("indodax v2 error -2010: Insufficient balance")

    async def no_sleep(*_):
        return None

    monkeypatch.setattr(client, "place_local_market_sell", reject_sell)
    monkeypatch.setattr("executor.helpers.asyncio.sleep", no_sleep)

    order, err = await engine._liquidate_unhedged_spot(
        "indodax:riveridr__okx:river_usdt_swap",
        "riveridr",
        15.0,
        local_exchange="indodax",
    )
    assert order is None
    assert err is not None
    assert await engine.order_registry.active_records() == {}


@pytest.mark.asyncio
async def test_periodic_recovery_clears_order_recovery_unverified_without_active_position(fake_redis):
    client = MockExchangeClient()
    engine = _engine(fake_redis, client=client, mock_mode=True)
    pair_tag = "indodax:shellidr__okx:shell_usdt_swap"
    engine._mark_failed(
        pair_tag,
        "ORDER_RECOVERY_UNVERIFIED",
        "transient phantom",
        state=PositionState.RECONCILIATION_REQUIRED,
    )
    await engine._run_order_recovery_lifecycle_with_lock()
    assert engine.states[pair_tag] == PositionState.IDLE
    assert pair_tag not in engine._recovery_scope_halts


@pytest.mark.asyncio
async def test_recovered_hedge_fill_is_not_double_counted(fake_redis):
    """Two executors reconciling the same futures hedge must converge on the
    same watermark: the second adoption sees the fill already journaled."""
    engine = await _build(fake_redis, MockExchangeClient())
    parent = _entry_record(hedged_quantity=0.0)
    await engine.order_registry.register(parent)

    hedge_record = OrderRecord(
        local_order_id="hedge-local-1",
        client_order_id="hedge-coid-1",
        exchange_order_id="hedge-venue-1",
        pair_key=PAIR_TAG,
        exchange="binance",
        symbol="BTCUSDT",
        market_type="perpetual",
        order_role=OrderRole.HEDGE.value,
        side="sell",
        order_type="market",
        price=50000.0,
        original_quantity=0.005,
        filled_quantity=0.005,
        remaining_quantity=0.0,
        status="closed",
        recovery_context={
            "parent_spot_exchange": parent.exchange,
            "parent_spot_order_id": parent.exchange_order_id,
            "parent_spot_client_order_id": parent.client_order_id,
        },
    )
    await engine.order_registry.register(hedge_record)

    venue_order = {
        "id": "hedge-venue-1",
        "status": "closed",
        "filled": 0.005,
    }

    assert await engine._reconcile_recovered_entry_hedge(
        hedge_record, venue_order, PAIR_TAG
    )
    first = await engine.order_registry.load(parent.local_order_id)
    assert first.hedged_quantity == pytest.approx(0.005)

    # A second executor (or a replayed recovery) adopts the same hedge: the
    # fill must NOT be added again.
    replay = OrderRecord(
        local_order_id="hedge-local-1",
        client_order_id="hedge-coid-1",
        exchange_order_id="hedge-venue-1",
        pair_key=PAIR_TAG,
        exchange="binance",
        symbol="BTCUSDT",
        market_type="perpetual",
        order_role=OrderRole.HEDGE.value,
        side="sell",
        order_type="market",
        price=50000.0,
        original_quantity=0.005,
        filled_quantity=0.005,
        remaining_quantity=0.0,
        status="closed",
        recovery_context={
            "parent_spot_exchange": parent.exchange,
            "parent_spot_order_id": parent.exchange_order_id,
            "parent_spot_client_order_id": parent.client_order_id,
        },
    )
    await engine.order_registry.register(replay)
    assert await engine._reconcile_recovered_entry_hedge(
        replay, venue_order, PAIR_TAG
    )
    second = await engine.order_registry.load(parent.local_order_id)
    assert second.hedged_quantity == pytest.approx(0.005), (
        "reconciling the same hedge twice must not double the watermark"
    )


@pytest.mark.asyncio
async def test_terminal_older_entry_with_newer_pending_order_is_retained_for_reconciliation(fake_redis):
    """A late terminal fill must not be retired or attached to a newer entry."""
    client = MockExchangeClient()
    client.orders["501"] = _venue_order(
        id="501",
        clientOrderId="btc-idr-entry-7",
        filled=0.004,
        status="closed",
    )
    engine = await _build(fake_redis, client)
    older = _entry_record(
        client_order_id="btc-idr-entry-7",
        exchange_order_id="501",
        status="open",
        filled_quantity=0.0,
        remaining_quantity=0.01,
    )
    await engine.order_registry.register(older)

    newer_pending = {
        "order_id": "902",
        "client_order_id": "btc-idr-entry-8",
        "symbol": "btc_idr",
        "global_symbol": "BTCUSDT",
        "local_exchange": "indodax",
        "global_exchange": "binance",
        "qty": 0.01,
        "filled": 0.0,
        "hedged_short_qty": 0.0,
    }
    engine.pending_entry_orders[PAIR_TAG] = newer_pending
    engine.states[PAIR_TAG] = PositionState.ENTRY_PENDING

    async def unexpected_hedge(*args, **kwargs):
        pytest.fail("older terminal fill must not be merged into the newer pending entry")

    engine._handle_entry_fills = unexpected_hedge

    await engine._reconcile_registered_order(older, "indodax", "btc_idr")

    assert engine.pending_entry_orders[PAIR_TAG] is newer_pending
    assert engine.pending_entry_orders[PAIR_TAG]["order_id"] == "902"
    assert engine.states[PAIR_TAG] == PositionState.RECONCILIATION_REQUIRED
    assert PAIR_TAG in engine._recovery_scope_halts

    pending_recovery = await engine.order_registry.pending_recovery_ids()
    assert older.local_order_id in pending_recovery
    stored = await engine.order_registry.find_by_client_id(
        "indodax", "btc-idr-entry-7"
    )
    assert stored is not None
    assert stored.status == "open"
    assert stored.recovery_status == RecoveryStatus.UNVERIFIED.value
    active = await engine.order_registry.active_records()
    assert older.local_order_id in active
    assert client.global_short_sells == []


@pytest.mark.asyncio
async def test_periodic_exit_adoption_does_not_double_count_partial_fill(fake_redis):
    """Re-adopting a resting EXIT_SPOT order preserves last_spot_fill watermark."""
    client = MockExchangeClient()
    client.orders["15601553"] = _venue_order(
        id="15601553", clientOrderId="beat-exit-1", side="sell",
        price=1485.0, amount=116.0, filled=16.8, status="open",
    )
    engine = await _build(fake_redis, client)
    pos = _position()
    pos.qty = 116.0
    pos.short_entry_usdt = 0.07769
    engine.active_positions[PAIR_TAG] = pos
    engine.states[PAIR_TAG] = PositionState.EXIT_PENDING

    record = OrderRecord(
        local_order_id=OrderRecord.local_id_for("indodax", "beat-exit-1", "15601553"),
        client_order_id="beat-exit-1",
        exchange_order_id="15601553",
        pair_key=PAIR_TAG,
        exchange="indodax",
        market_type="spot",
        symbol="btc_idr",
        side="sell",
        order_role=OrderRole.EXIT_SPOT.value,
        price=1485.0,
        original_quantity=116.0,
        filled_quantity=16.8,
        local_amount_spec=LOCAL_SPEC,
    )
    await engine.order_registry.register(record)

    await engine._adopt_resting_exit_order(record, PAIR_TAG, LOCAL_SPEC)
    await engine._process_pending_exit_bound(PAIR_TAG)
    assert pos.unhedged_exit_base_qty == pytest.approx(16.8)

    # Simulate periodic recovery sweep re-adopting the same resting order
    reloaded = await engine.order_registry.load(record.local_order_id)
    await engine._adopt_resting_exit_order(reloaded, PAIR_TAG, LOCAL_SPEC)
    await engine._process_pending_exit_bound(PAIR_TAG)
    assert pos.unhedged_exit_base_qty == pytest.approx(16.8)


def test_record_accepted_client_ids_uses_global_fut_for_perpetual_orders():
    """Perpetual orders on OKX must match OKX wire clientOrderId even when local leg is Indodax."""
    from types import SimpleNamespace
    from executor.recovery_registry import _record_accepted_client_ids
    from executor.venues import get_venue

    logical_id = "indodax-be-1ecf64a4-unwind-598886363"
    okx_wire_id = get_venue("okx").format_client_order_id(logical_id)
    owner = SimpleNamespace(
        local=SimpleNamespace(id="indodax"),
        global_fut=SimpleNamespace(id="okx"),
        _local_broker_prefix="",
        _global_broker_prefix="",
    )
    record = OrderRecord(
        local_order_id="exit-fut-1",
        client_order_id=logical_id,
        exchange="okx",
        market_type="perpetual",
        symbol="BEAT/USDT:USDT",
        side="buy",
        order_role=OrderRole.EXIT_FUTURES.value,
    )
    accepted = _record_accepted_client_ids(record, owner)
    assert okx_wire_id in accepted


@pytest.mark.asyncio
async def test_zero_fill_older_terminal_entry_is_retired_without_halting_newer_entry(fake_redis):
    """A canceled 0-fill older entry must be retired cleanly without halting a newer pending entry."""
    client = MockExchangeClient()
    client.orders["927718605"] = _venue_order(
        id="927718605",
        clientOrderId="toko-spx-entry-old",
        filled=0.0,
        status="canceled",
    )
    engine = await _build(fake_redis, client)
    older = _entry_record(
        client_order_id="toko-spx-entry-old",
        exchange_order_id="927718605",
        status="open",
        filled_quantity=0.0,
        remaining_quantity=38.0,
    )
    await engine.order_registry.register(older)

    newer_pending = {
        "order_id": "927718920",
        "client_order_id": "toko-spx-entry-new",
        "symbol": "toko:SPX_IDR",
        "global_symbol": "SPX-USDT-SWAP",
        "local_exchange": "tokocrypto",
        "global_exchange": "okx",
        "qty": 37.0,
        "filled": 0.0,
        "hedged_short_qty": 0.0,
    }
    engine.pending_entry_orders[PAIR_TAG] = newer_pending
    engine.states[PAIR_TAG] = PositionState.ENTRY_PENDING

    await engine._reconcile_registered_order(older, "indodax", "btc_idr")

    assert engine.states[PAIR_TAG] == PositionState.ENTRY_PENDING
    assert PAIR_TAG not in engine._recovery_scope_halts
    assert older.local_order_id not in await engine.order_registry.pending_recovery_ids()
    assert older.local_order_id not in await engine.order_registry.active_records()


@pytest.mark.asyncio
async def test_rollback_strips_toko_venue_prefix_and_no_ghost_intent_on_zero_balance(fake_redis):
    """_sellable_spot_quantity strips 'toko:' prefix and 0-balance rollback leaves no ghost intent."""
    client = MockExchangeClient()
    client.set_spot_balance("SPX", 37.0)
    engine = _engine(fake_redis, client=client, mock_mode=True)

    sellable = await engine._sellable_spot_quantity(
        "toko:SPX_IDR",
        37.0,
        AmountSpec("BASE", 0.01, 0.01, 1.0),
        0.01,
    )
    assert sellable == pytest.approx(37.0)

    # Now set SPX balance to 0 and verify no ghost ROLLBACK intent is registered
    client.set_spot_balance("SPX", 0.0)
    order, err = await engine._liquidate_unhedged_spot(
        "tokocrypto:toko:spx_idr__okx:spx_usdt_swap",
        "toko:SPX_IDR",
        37.0,
        amount_spec=AmountSpec("BASE", 0.01, 0.01, 1.0),
        local_exchange="tokocrypto",
    )
    assert order is None
    assert err is not None
    assert await engine.order_registry.active_records() == {}


@pytest.mark.asyncio
async def test_manual_required_terminal_entry_does_not_loop_or_reset_placed_time(fake_redis):
    """Once a filled terminal entry fails hedge/rollback, recovery must not re-run hedge/rollback or reset placed_time."""
    client = MockExchangeClient()
    client.orders["927718920"] = _venue_order(
        id="927718920",
        clientOrderId="toko-spx-entry-920",
        filled=37.0,
        amount=37.0,
        status="closed",
    )
    engine = await _build(fake_redis, client)
    original_placed = 1794959891.0
    order_info = {
        "order_id": "927718920",
        "client_order_id": "toko-spx-entry-920",
        "symbol": "toko:SPX_IDR",
        "global_symbol": "SPX-USDT-SWAP",
        "local_exchange": "tokocrypto",
        "global_exchange": "okx",
        "quote_asset": "IDR",
        "price": 5871.0,
        "qty": 37.0,
        "filled": 37.0,
        "hedged_short_qty": 0.0,
        "placed_time": original_placed,
        "usdt_idr_rate": 18314.5,
    }
    engine.pending_entry_orders[PAIR_TAG] = order_info
    record = _entry_record(
        client_order_id="toko-spx-entry-920",
        exchange_order_id="927718920",
        status="open",
        original_quantity=37.0,
        filled_quantity=37.0,
        remaining_quantity=0.0,
    )
    await engine.order_registry.register(record)

    hedge_attempts = 0

    async def fail_hedge(pt, oi, o):
        nonlocal hedge_attempts
        hedge_attempts += 1
        engine.states[pt] = PositionState.FAILED

    engine._handle_entry_fills = fail_hedge

    # First recovery pass runs _handle_entry_fills once and marks MANUAL_REQUIRED
    await engine._reconcile_registered_order(record, "indodax", "btc_idr")
    assert hedge_attempts == 1
    stored = await engine.order_registry.load(record.local_order_id)
    assert stored.is_manual_required is True
    assert stored.venue_status == "closed"

    # Second recovery pass must skip re-polling / re-hedging
    await engine._reconcile_registered_order(stored, "indodax", "btc_idr")
    assert hedge_attempts == 1
    assert order_info["placed_time"] == pytest.approx(original_placed)

    snap = engine.status_snapshot()
    assert snap["pending_orders"][0]["status"] == "HEDGE_FAILED"
    assert snap["pending_orders"][0]["created_at_ms"] == int(original_placed * 1000)


@pytest.mark.asyncio
async def test_order_sync_worker_syncs_and_retires_reconciled_records(fake_redis):
    """OrderSyncWorker mirrors live fill watermarks to Redis and counts per-quote open orders."""
    client = MockExchangeClient()
    engine = await _build(fake_redis, client)
    pair_tag = "tokocrypto:toko:spx_idr__okx:spx_usdt_swap"
    rec = OrderRecord(
        local_order_id=OrderRecord.local_id_for("tokocrypto", "toko-coid-1", "927718920"),
        client_order_id="toko-coid-1",
        exchange_order_id="927718920",
        pair_key=pair_tag,
        exchange="tokocrypto",
        market_type="spot",
        symbol="toko:SPX_IDR",
        side="buy",
        order_role=OrderRole.ENTRY.value,
        price=5871.0,
        original_quantity=37.0,
        filled_quantity=0.0,
        remaining_quantity=37.0,
        status="open",
    )
    await engine.order_registry.register(rec)
    engine.pending_entry_orders[pair_tag] = {
        "order_id": "927718920",
        "client_order_id": "toko-coid-1",
        "symbol": "toko:SPX_IDR",
        "quote_asset": "IDR",
        "local_exchange": "tokocrypto",
        "global_exchange": "okx",
        "price": 5871.0,
        "qty": 37.0,
        "filled": 15.0,
        "hedged_short_qty": 15.0,
        "placed_time": time.time(),
    }

    assert engine._spot_open_order_count("tokocrypto") == 1
    assert engine._spot_open_order_count("tokocrypto:idr") == 1
    assert engine._spot_open_order_count("tokocrypto:usdt") == 0

    res = await engine.order_sync_worker.sync_once()
    assert res["synced"] == 1
    updated = await engine.order_registry.load(rec.local_order_id)
    assert updated.filled_quantity == pytest.approx(15.0)
    assert updated.hedged_quantity == pytest.approx(15.0)




@pytest.mark.parametrize(
    ("age_ms", "restore_parent_position"),
    [
        (240_000, True),   # Age alone is not proof of venue rejection.
        (10_000, False),   # Missing parent position is not proof either.
    ],
)
@pytest.mark.asyncio
async def test_unacknowledged_not_found_is_never_auto_retired(
    fake_redis, age_ms, restore_parent_position
):
    """NOT_FOUND remains ambiguous regardless of age or missing parent state."""
    client = MockExchangeClient()

    async def missing_order(client_order_id, symbol, amount_spec=None):
        return None

    client.fetch_local_order_by_client_id = missing_order
    engine = await _build(fake_redis, client)
    if restore_parent_position:
        engine.active_positions[PAIR_TAG] = _position()

    intent = _entry_record(
        client_order_id=f"btc-idr-entry-aged-{age_ms}",
        exchange_order_id="",
        status="submitting",
        created_at=int(time.time() * 1000) - age_ms,
    )
    await engine.order_registry.register(intent)

    await engine._reconcile_registered_order(intent, "indodax", "btc_idr")

    pending = await engine.order_registry.pending_recovery_ids()
    active = await engine.order_registry._redis_active_records()
    stored = await engine.order_registry.find_by_client_id(
        "indodax", intent.client_order_id
    )
    assert intent.local_order_id in pending
    assert intent.local_order_id in active
    assert stored is not None
    assert stored.status == "submitting"
    assert PAIR_TAG in engine._recovery_scope_halts


async def test_zero_fill_terminal_entry_without_context_retires_cleanly(fake_redis):
    engine = _engine(fake_redis)
    record = OrderRecord(
        local_order_id=OrderRecord.local_id_for("indodax", "entry-test-zero", "12345"),
        client_order_id="entry-test-zero",
        exchange="indodax",
        symbol="btcidr",
        pair_key=PAIR_TAG,
        order_role="ENTRY",
        side="buy",
        original_quantity=10.0,
        filled_quantity=0.0,
        hedged_quantity=0.0,
        status="canceled",
        venue_status="canceled",
        exchange_order_id="12345",
        recovery_context=None,
    )
    await engine.order_registry.register(record)
    res = await engine._finalize_terminal_entry(record, {"status": "canceled", "filled": 0.0}, PAIR_TAG, None)
    assert res is True
    assert record.lifecycle_state == "RECONCILED"
    assert record.local_order_id not in await engine.order_registry.pending_recovery_ids()
    assert PAIR_TAG not in engine.states




@pytest.mark.asyncio
@pytest.mark.parametrize(
    "venue_order",
    [
        {"id": "501", "status": "canceled"},
        {"id": "501", "status": "canceled", "filled": None},
        {"id": "other-order", "status": "canceled", "filled": 0.0},
        {"id": "501", "status": "canceled", "filled": float("nan")},
        {"id": "501", "status": "canceled", "filled": -0.01},
    ],
)
async def test_force_close_preflight_retains_pending_entry_on_unverified_fill(
    fake_redis, venue_order
):
    """Force-close must not proceed on a cancel/fetch snapshot with uncertain order identity or fills."""
    client = MockExchangeClient()
    client.cancel_local_order = AsyncMock(return_value=None)
    client.fetch_local_order = AsyncMock(return_value=venue_order)
    engine = await _build(fake_redis, client)
    engine.pending_entry_orders[PAIR_TAG] = {
        "order_id": "501",
        "symbol": "btc_idr",
        "qty": 0.01,
        "filled": 0.004,
    }
    engine._handle_entry_fills = AsyncMock()

    assert await engine._cancel_pending_entry_for_force_close(PAIR_TAG) is False
    assert PAIR_TAG in engine.pending_entry_orders
    engine._handle_entry_fills.assert_not_awaited()
