from types import SimpleNamespace

import pytest

from executor.engine_recovery import EngineRecoveryMixin


class _Claims:
    enabled = True

    def __init__(self, rows):
        self.rows = rows
        self.submitted = []
        self.confirmed = []
        self.abandoned = []
        self.zero_fill = []

    async def list_unresolved_claims(self, *, limit=1000):
        return [dict(row) for row in self.rows if row["status"] in ("CLAIMED", "SUBMITTED")][:limit]

    async def mark_submitted(self, claim_key, client_order_id):
        row = next(r for r in self.rows if r["claim_key"] == claim_key)
        if row["hedge_client_order_id"] != client_order_id:
            return False
        row["status"] = "SUBMITTED"
        self.submitted.append((claim_key, client_order_id))
        return True

    async def mark_confirmed(self, claim_key, quantity, client_order_id):
        row = next(r for r in self.rows if r["claim_key"] == claim_key)
        if row["hedge_client_order_id"] != client_order_id:
            return False
        row["status"] = "CONFIRMED"
        row["confirmed_qty"] = quantity
        self.confirmed.append((claim_key, quantity, client_order_id))
        return True

    async def mark_abandoned(self, claim_key, client_order_id, reason):
        row = next(r for r in self.rows if r["claim_key"] == claim_key)
        if row["hedge_client_order_id"] != client_order_id:
            return False
        row["status"] = "ABANDONED"
        self.abandoned.append((claim_key, client_order_id, reason))
        return True

    async def mark_zero_fill_terminal(self, claim_key, client_order_id, reason):
        row = next(r for r in self.rows if r["claim_key"] == claim_key)
        if row["hedge_client_order_id"] != client_order_id:
            return False
        row["status"] = "ABANDONED"
        self.zero_fill.append((claim_key, client_order_id, reason))
        return True


class _Ledger:
    def __init__(self, attempt):
        self.attempt = attempt
        self.found = []
        self.not_found = []
        self.unknown = []

    async def get_submit_attempt_by_client_order_id(self, client_order_id):
        if self.attempt and self.attempt["client_order_id"] == client_order_id:
            return dict(self.attempt)
        return None

    async def reconcile_submit_attempt_found(self, client_order_id, order):
        self.found.append((client_order_id, order))
        self.attempt["status"] = "ACKNOWLEDGED"

    async def reconcile_submit_attempt_not_found(self, client_order_id, *, evidence):
        self.not_found.append((client_order_id, evidence))

    async def mark_submit_unknown(self, client_order_id, error):
        self.unknown.append((client_order_id, error))
        self.attempt["status"] = "UNKNOWN"


class _Venue:
    def __init__(self, order):
        self.order = order
        self.calls = []

    async def fetch_global_order_by_client_id(self, client_order_id, symbol, amount_spec):
        self.calls.append((client_order_id, symbol, amount_spec))
        return self.order


class _Base:
    def __init__(self, venue):
        self.venue = venue
        self.routes = []

    def for_venue(self, exchange, market):
        self.routes.append((exchange, market))
        return self.venue


class _Registry:
    def __init__(self):
        self.record = SimpleNamespace(
            exchange_order_id="",
            status="submitting",
            filled_quantity=0.0,
            original_quantity=0.01,
            remaining_quantity=0.01,
            average_fill_price=0.0,
            venue_client_order_id="",
        )
        self.registered = []

    async def find_by_client_id(self, exchange, client_order_id):
        assert exchange == "okx"
        assert client_order_id == "hdg-claim-1"
        return self.record

    async def register(self, record):
        self.registered.append(record)


class _Engine(EngineRecoveryMixin):
    def __init__(self, claim, attempt, order):
        self.config = SimpleNamespace(mock_mode=False)
        self.hedge_claims = _Claims([claim])
        self.global_stop = _Ledger(attempt)
        self._base_client = _Base(_Venue(order))
        self.order_registry = _Registry()
        self.halts = []
        self.gate_refreshed = False
        self.failures = []

    @property
    def venue(self):
        return self._base_client.venue

    def _halt_exposure_scope(self, scope, reason):
        self.halts.append((scope, reason))

    def _refresh_entry_gate(self):
        self.gate_refreshed = True

    async def _publish_execution_failure(self, *args, **kwargs):
        self.failures.append((args, kwargs))


def _claim(status="CLAIMED"):
    return {
        "claim_key": "tokocrypto:spot-1:10000000",
        "parent_spot_exchange": "tokocrypto",
        "parent_spot_order_id": "spot-1",
        "parent_spot_client_order_id": "spot-client-1",
        "cumulative_spot_filled": 0.01,
        "target_hedge_qty": 0.01,
        "residual_qty": 0.01,
        "hedge_ratio": 1.0,
        "futures_exchange": "okx",
        "futures_symbol": "BTC/USDT:USDT",
        "hedge_client_order_id": "hdg-claim-1",
        "status": status,
        "confirmed_qty": 0.0,
    }


def _attempt(status="SUBMITTING"):
    return {
        "client_order_id": "hdg-claim-1",
        "exchange": "okx",
        "market_type": "perpetual",
        "symbol": "BTC/USDT:USDT",
        "side": "sell",
        "order_type": "market",
        "reduce_only": False,
        "quantity": 0.01,
        "price": 50000.0,
        "pair_key": "tokocrypto__okx__btc",
        "amount_spec": {"unit": "BASE", "step": 0.001, "base_per_unit": 1},
        "recovery_context": {
            "hedge_claim_key": "tokocrypto:spot-1:10000000",
            "hedge_client_order_id": "hdg-claim-1",
            "parent_spot_exchange": "tokocrypto",
            "parent_spot_order_id": "spot-1",
            "parent_spot_client_order_id": "spot-client-1",
        },
        "status": status,
    }


def _order(status="open", filled=0.0):
    return {
        "id": "futures-order-1",
        "clientOrderId": "hdg-claim-1",
        "symbol": "BTC/USDT:USDT",
        "status": status,
        "amount": 0.01,
        "filled": filled,
        "remaining": 0.01 - filled,
    }


@pytest.mark.asyncio
async def test_startup_hedge_claim_exact_id_adopts_open_futures_order():
    engine = _Engine(_claim(), _attempt(), _order("open", 0.002))

    assert await engine._reconcile_durable_hedge_claims() is True
    assert engine._base_client.routes == [("okx", "futures")]
    assert engine.venue.calls == [
        ("hdg-claim-1", "BTC/USDT:USDT", _attempt()["amount_spec"])
    ]
    assert engine.global_stop.found
    assert engine.hedge_claims.submitted == [(_claim()["claim_key"], "hdg-claim-1")]
    assert engine.order_registry.record.exchange_order_id == "futures-order-1"
    assert engine.order_registry.record.status == "open"
    assert not engine.halts


@pytest.mark.asyncio
async def test_startup_hedge_claim_not_found_remains_unresolved_and_blocks_entry():
    engine = _Engine(_claim(), _attempt(), None)

    assert await engine._reconcile_durable_hedge_claims() is False
    assert engine.global_stop.not_found
    assert engine.hedge_claims.abandoned == []
    assert engine.hedge_claims.rows[0]["status"] == "CLAIMED"
    assert engine.halts and engine.halts[0][0] == "*"
    assert engine.gate_refreshed


@pytest.mark.asyncio
async def test_startup_hedge_claim_full_terminal_fill_confirms_claim():
    engine = _Engine(
        _claim("SUBMITTED"),
        _attempt("ACKNOWLEDGED"),
        _order("closed", 0.01),
    )

    assert await engine._reconcile_durable_hedge_claims() is True
    assert engine.hedge_claims.confirmed == [
        (_claim()["claim_key"], 0.01, "hdg-claim-1")
    ]


@pytest.mark.asyncio
async def test_startup_hedge_claim_partial_terminal_fill_is_not_released():
    engine = _Engine(
        _claim("SUBMITTED"),
        _attempt("ACKNOWLEDGED"),
        _order("canceled", 0.004),
    )

    assert await engine._reconcile_durable_hedge_claims() is False
    assert engine.hedge_claims.confirmed == []
    assert engine.hedge_claims.zero_fill == []
    assert engine.halts


@pytest.mark.asyncio
@pytest.mark.parametrize("terminal_status", ["ABORTED", "REJECTED"])
async def test_startup_terminal_hedge_submit_keeps_claim_until_spot_flat_is_proven(
    terminal_status,
):
    engine = _Engine(_claim(), _attempt(terminal_status), None)

    assert await engine._reconcile_durable_hedge_claims() is False
    assert engine.venue.calls == []
    assert engine.hedge_claims.abandoned == []
    assert engine.hedge_claims.rows[0]["status"] == "CLAIMED"
    assert engine.halts and engine.halts[0][0] == "*"
    assert engine.gate_refreshed


@pytest.mark.asyncio
async def test_startup_mismatched_parent_intent_never_releases_terminal_claim():
    attempt = _attempt("ABORTED")
    attempt["recovery_context"]["parent_spot_client_order_id"] = "other-spot-client"
    engine = _Engine(_claim(), attempt, None)

    assert await engine._reconcile_durable_hedge_claims() is False
    assert engine.venue.calls == []
    assert engine.hedge_claims.abandoned == []
    assert engine.hedge_claims.rows[0]["status"] == "CLAIMED"
    assert engine.halts


@pytest.mark.parametrize("missing_value", ["absent", None])
async def test_startup_terminal_zero_fill_requires_explicit_filled_field(missing_value):
    order = _order("canceled", 0.0)
    if missing_value == "absent":
        order.pop("filled")
    else:
        order["filled"] = None
    engine = _Engine(
        _claim("SUBMITTED"),
        _attempt("ACKNOWLEDGED"),
        order,
    )

    assert await engine._reconcile_durable_hedge_claims() is False
    assert engine.hedge_claims.zero_fill == []
    assert engine.hedge_claims.rows[0]["status"] == "SUBMITTED"
    assert engine.halts and engine.halts[0][0] == "*"
    assert engine.gate_refreshed


@pytest.mark.asyncio
async def test_recovered_submit_order_without_explicit_fill_is_not_adopted():
    registry = _Registry()
    engine = SimpleNamespace(order_registry=registry)
    order = {
        "id": "futures-order-1",
        "clientOrderId": "hdg-claim-1",
        "status": "canceled",
        "amount": 0.01,
        # Deliberately omit "filled": absence is not proof of zero fill.
    }

    with pytest.raises(RuntimeError, match="omits explicit filled quantity"):
        await EngineRecoveryMixin._persist_reconciled_submit_order(
            engine, "okx", "hdg-claim-1", order
        )

    assert registry.registered == []
    assert registry.record.exchange_order_id == ""
    assert registry.record.status == "submitting"
    assert registry.record.filled_quantity == 0.0
    assert registry.record.remaining_quantity == 0.01

@pytest.mark.asyncio
async def test_recovered_submit_order_with_mismatched_client_id_is_not_adopted():
    registry = _Registry()
    engine = SimpleNamespace(order_registry=registry)
    order = _order("open", 0.002)
    order["clientOrderId"] = "different-client-id"

    with pytest.raises(RuntimeError, match="does not match the durable submit intent"):
        await EngineRecoveryMixin._persist_reconciled_submit_order(
            engine, "okx", "hdg-claim-1", order
        )

    assert registry.registered == []
    assert registry.record.exchange_order_id == ""
    assert registry.record.status == "submitting"
    assert registry.record.filled_quantity == 0.0
    assert registry.record.remaining_quantity == 0.01

