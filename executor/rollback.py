"""Hedge-failure rollback: spot liquidate, ambiguity guard, reserve release.

Extracted from executor/entry.py; mixed into ArbitrageEngine so the self.*
state and helper methods stay on one object.
"""

import json
import logging
import math
import time
from typing import Any, Dict, Optional

from executor import helpers
from executor.helpers import (
    RetryExhausted,
    build_client_order_id,
    retry_with_backoff,
    is_explicit_rate_limit_rejection,
    is_transient_settlement_error,
)
from executor.models import OrderRole, PositionState
from executor.quantity import AmountSpec
from executor.derisk_fence import derisk_fence

logger = logging.getLogger("executor.engine")


class RollbackMixin:
    """Emergency unwind when the global futures short cannot be opened."""

    async def _liquidate_unhedged_spot(
        self,
        pair_tag: str,
        symbol: str,
        unhedged_delta: float,
        amount_spec: Any = None,
        legacy_amount_step: float = 0.0,
        local_exchange: str = "",
    ) -> tuple[Optional[Dict[str, Any]], Optional[Exception]]:
        """
        Market-sells the unhedged spot quantity back to quote.

        Returns ``(order, error)``: the order is None when every attempt failed,
        and ``error`` then carries the last failure so the operator event can say
        what went wrong.
        """
        max_retries = 4  # 5 total attempts
        venue_exchange = local_exchange or getattr(self.config, "local_exchange_name", "")

        # Shrink the requested sell to the balance the venue actually lets us
        # move BEFORE registering a durable order intent. If nothing is
        # sellable right now, no venue submission is attempted and no phantom
        # ROLLBACK intent is left in the recovery index.
        sell_qty = await self._sellable_spot_quantity(
            symbol, unhedged_delta, amount_spec, legacy_amount_step
        )
        if sell_qty <= 0:
            logger.critical(
                "[Hedge Rollback] %s: no sellable %s balance on %s (requested %s); "
                "MANUAL INTERVENTION REQUIRED",
                pair_tag, symbol, venue_exchange, unhedged_delta,
            )
            return None, RuntimeError(
                f"no sellable {symbol} balance on {venue_exchange}; "
                f"requested {unhedged_delta}"
            )
        if sell_qty < unhedged_delta:
            logger.critical(
                "[Hedge Rollback] %s: clamping rollback %s -> %s %s to the "
                "sellable venue balance",
                pair_tag, unhedged_delta, sell_qty, symbol,
            )

        # One id for the whole retry sequence: every attempt is the same logical
        # order, so the venue can reject duplicates rather than sell twice.
        seq = self._next_order_seq()
        rollback_coid = build_client_order_id(pair_tag, "rollback", seq)
        await self._register_order_intent(
            pair_tag, rollback_coid,
            exchange=venue_exchange,
            market_type="spot", symbol=symbol,
            role=OrderRole.ROLLBACK.value, side="sell",
            order_type="market", price=0.0, quantity=unhedged_delta,
            local_amount_spec=amount_spec,
            required=False,
        )
        try:
            async def _fenced_rollback_sell():
                # Emergency unwind: STOP must never block removing exposure, but
                # the submit still serializes against STOP and other submits.
                async with derisk_fence(self, client_order_id=rollback_coid):
                    return await self.client.place_local_market_sell(
                        symbol,
                        sell_qty,
                        client_order_id=rollback_coid,
                        amount_spec=amount_spec
                        or (
                            AmountSpec(
                                unit="BASE",
                                step=legacy_amount_step,
                                minimum=legacy_amount_step,
                                base_per_unit=1.0,
                            )
                            if legacy_amount_step > 0
                            else None
                        ),
                    )

            emergency_order = await retry_with_backoff(
                _fenced_rollback_sell,
                max_retries=max_retries,
                base_delay=0.5,
                label=f"hedge rollback sell {symbol} for {pair_tag}",
                retry_if=lambda exc: (
                    is_explicit_rate_limit_rejection(exc)
                    or is_transient_settlement_error(exc)
                ),
            )
        except RetryExhausted as exhausted:
            rejection_check = getattr(self, "_is_definitive_order_rejection", None)
            if callable(rejection_check) and rejection_check(exhausted.last_error):
                await self._mark_order_submission_rejected(venue_exchange, rollback_coid)
            logger.critical(
                f"[Hedge Rollback] FAILED to liquidate spot leg for {pair_tag} after "
                f"{exhausted.attempts} attempts: {exhausted.last_error}. "
                f"MANUAL INTERVENTION REQUIRED: {unhedged_delta} {symbol} is UNHEDGED."
            )
            return None, exhausted.last_error
        if not isinstance(emergency_order, dict):
            return None, RuntimeError("spot rollback returned no verifiable order")
        status = str(emergency_order.get("status", "")).lower()
        order_id = str(emergency_order.get("id") or "")
        if status not in ("closed", "filled") and order_id:
            try:
                verified = await self.client.fetch_local_order(order_id, symbol)
                if isinstance(verified, dict) and verified.get("id"):
                    emergency_order = verified
                    status = str(emergency_order.get("status", "")).lower()
            except Exception:
                logger.debug("[Hedge Rollback] follow-up order verification failed for %s", order_id)
        self.supabase.order(
            pair_tag,
            "rollback",
            venue_exchange,
            "spot",
            symbol,
            emergency_order,
            client_order_id=rollback_coid,
            is_mock=bool(getattr(self.config, "mock_mode", False)),
        )
        await self._register_order(
            pair_tag,
            rollback_coid,
            emergency_order,
            exchange=venue_exchange,
            market_type="spot",
            symbol=symbol,
            role=OrderRole.ROLLBACK.value,
            side="sell",
            order_type="market",
            price=helpers.extract_fill_price(emergency_order),
            quantity=unhedged_delta,
        )
        if status not in ("closed", "filled"):
            return None, RuntimeError(
                f"spot rollback is not terminal (status={status or 'unknown'})"
            )
        try:
            filled = float(emergency_order.get("filled") or 0.0)
        except (TypeError, ValueError):
            filled = 0.0
        tolerance = max(1e-12, sell_qty * 1e-8)
        if filled + tolerance < sell_qty:
            return None, RuntimeError(
                f"spot rollback fill incomplete: requested={sell_qty}, filled={filled}"
            )
        # Check if the shortfall is purely due to spot entry fee deduction on base asset
        fee_tolerance = max(1e-8, unhedged_delta * 0.01)
        if amount_spec:
            step_val = float(getattr(amount_spec, "step", 0.0) or (amount_spec.get("step") if isinstance(amount_spec, dict) else 0.0) or 0.0)
            fee_tolerance = max(fee_tolerance, step_val * 2)

        if filled + tolerance < unhedged_delta:
            if (unhedged_delta - filled) <= fee_tolerance:
                logger.info(
                    "[Hedge Rollback] %s: spot rollback sold %s of %s (shortfall %s is within base fee deduction tolerance); fully unwound",
                    pair_tag, filled, unhedged_delta, unhedged_delta - filled,
                )
                return emergency_order, None
            # The sellable balance was smaller than the unhedged exposure: the
            # remainder is still unhedged and must reach the operator, but the
            # order we could place did fill, so it is not an ambiguous failure.
            remaining = unhedged_delta - filled
            logger.critical(
                "[Hedge Rollback] %s: partially unwound; %.8f %s of %.8f remains "
                "UNHEDGED - MANUAL INTERVENTION REQUIRED",
                pair_tag, remaining, symbol, unhedged_delta,
            )
            return emergency_order, RuntimeError(
                f"spot rollback covered {filled} of {unhedged_delta} {symbol}; "
                f"{remaining} remains unhedged"
            )
        return emergency_order, None

    async def _sellable_spot_quantity(
        self,
        symbol: str,
        requested_qty: float,
        amount_spec: Any = None,
        legacy_amount_step: float = 0.0,
    ) -> float:
        """Largest amount the venue will let us sell right now.

        Returns 0.0 when the probe fails or the free balance is below the
        venue's step/minimum, so the caller can report an honest manual-action
        state instead of retrying an impossible order.
        """
        base_asset = helpers.extract_base_asset(symbol)
        fetch = getattr(self.client, "fetch_spot_free_balance", None)
        if not callable(fetch):
            return float(requested_qty)
        try:
            free = float(await fetch(base_asset) or 0.0)
        except Exception as exc:
            logger.warning(
                "[Hedge Rollback] free %s balance probe failed (%s); "
                "falling back to the requested quantity",
                base_asset, exc,
            )
            return float(requested_qty)
        if not math.isfinite(free) or free <= 0:
            return 0.0
        spec = amount_spec
        if isinstance(spec, dict):
            try:
                spec = AmountSpec.from_dict(spec)
            except Exception:
                spec = None
        if spec is None and legacy_amount_step > 0:
            spec = AmountSpec(
                unit="BASE", step=legacy_amount_step,
                minimum=legacy_amount_step, base_per_unit=1.0,
            )
        step = 0.0
        minimum = 0.0
        if spec is not None:
            try:
                step = float(getattr(spec, "step", 0.0) or (spec.get("step") if isinstance(spec, dict) else 0.0) or 0.0)
                minimum = float(getattr(spec, "minimum", 0.0) or (spec.get("min") if isinstance(spec, dict) else 0.0) or 0.0)
            except (TypeError, ValueError):
                step = minimum = 0.0
        qty = min(float(requested_qty), free)
        if step > 0:
            qty = math.floor(round(qty / step, 9)) * step
        if qty <= 0 or (minimum > 0 and qty + 1e-12 < minimum):
            return 0.0
        return qty

    async def _hedge_may_be_open(
        self, pair_tag: str, global_symbol: str, error: Exception,
        expected_short_qty: float = 0.0,
    ) -> bool:
        """
        Return True unless the venue proves the expected SHORT quantity exactly.

        A rollback amount is derived from confirmed hedge fills. Treating any
        position with the same absolute quantity as that short is unsafe: a
        LONG, an under-sized short, or an over-sized short changes the net
        exposure differently. Only a valid position snapshot whose short
        quantity matches the durable fill watermark and has no long leg may
        authorize an automatic spot rollback.
        """
        if not global_symbol:
            return True
        try:
            expected = float(expected_short_qty or 0.0)
        except (TypeError, ValueError):
            return True
        if not math.isfinite(expected) or expected < 0:
            logger.critical(
                "[Hedge Ambiguity] %s: invalid expected futures short quantity %r; spot rollback blocked",
                pair_tag, expected_short_qty,
            )
            return True
        try:
            positions = await self.client.fetch_positions(global_symbol)
        except AttributeError:
            logger.warning(
                "[Hedge Ambiguity] %s: client lacks fetch_positions; treating hedge state as unknown",
                pair_tag,
            )
            return True
        except Exception as exc:
            logger.warning(
                "[Hedge Ambiguity] %s: position query failed (%s); treating hedge state as unknown",
                pair_tag, exc,
            )
            return True
        if not isinstance(positions, (list, tuple)):
            logger.critical(
                "[Hedge Ambiguity] %s: malformed futures position collection; spot rollback blocked",
                pair_tag,
            )
            return True

        short_exposure = 0.0
        long_exposure = 0.0
        for position in positions:
            if not isinstance(position, dict):
                logger.critical(
                    "[Hedge Ambiguity] %s: malformed futures position; spot rollback blocked",
                    pair_tag,
                )
                return True
            info = position.get("info") or {}
            if not isinstance(info, dict):
                logger.critical(
                    "[Hedge Ambiguity] %s: malformed futures position info; spot rollback blocked",
                    pair_tag,
                )
                return True

            side = str(
                position.get("side")
                or position.get("positionSide")
                or info.get("posSide")
                or info.get("positionSide")
                or "",
            ).strip().lower()
            raw_contracts = position.get("contracts")
            if raw_contracts is not None:
                try:
                    qty = abs(float(raw_contracts)) * abs(
                        float(position.get("contractSize") or 1.0)
                    )
                except (TypeError, ValueError):
                    return True
                if not math.isfinite(qty):
                    return True
                if qty <= 1e-12:
                    continue
                if side == "short":
                    short_exposure += qty
                elif side == "long":
                    long_exposure += qty
                elif side in {"", "both"}:
                    raw_amount = position.get("positionAmt", info.get("positionAmt"))
                    if raw_amount is None:
                        return True
                    try:
                        signed_amount = float(raw_amount)
                    except (TypeError, ValueError):
                        return True
                    if not math.isfinite(signed_amount) or abs(signed_amount) <= 1e-12:
                        return True
                    if signed_amount < 0:
                        short_exposure += qty
                    else:
                        long_exposure += qty
                else:
                    return True
                continue

            raw_amount = position.get("positionAmt", info.get("positionAmt"))
            if raw_amount is None:
                return True
            try:
                signed_amount = float(raw_amount)
            except (TypeError, ValueError):
                return True
            if not math.isfinite(signed_amount):
                return True
            qty = abs(signed_amount)
            if qty <= 1e-12:
                continue
            if side == "short":
                short_exposure += qty
            elif side == "long":
                long_exposure += qty
            elif side in {"", "both"}:
                if signed_amount < 0:
                    short_exposure += qty
                else:
                    long_exposure += qty
            else:
                return True

        tolerance = max(1e-12, expected * 1e-4)
        if long_exposure > tolerance:
            logger.critical(
                "[Hedge Ambiguity] %s: venue reports LONG futures exposure %.8f on %s; "
                "automatic spot rollback blocked (expected short %.8f)",
                pair_tag, long_exposure, global_symbol, expected,
            )
            return True
        if abs(short_exposure - expected) > tolerance:
            logger.critical(
                "[Hedge Ambiguity] %s: venue short quantity %.8f does not match confirmed "
                "hedge quantity %.8f on %s; automatic spot rollback blocked",
                pair_tag, short_exposure, expected, global_symbol,
            )
            return True
        return False

    async def _verify_ambiguous_hedge_absent(
        self, pair_tag: str, order_info: dict, client_order_id: str,
        error: Exception, requested_quantity: float,
    ) -> tuple[bool, str]:
        """Prove both hedge order absence and flat futures exposure before unwind."""
        global_symbol = str(order_info.get("global_symbol") or "")
        lookup = getattr(self.client, "fetch_global_order_by_client_id", None)
        if not global_symbol or not client_order_id or not callable(lookup):
            return False, "futures order lookup is unavailable"
        try:
            order = await lookup(client_order_id, global_symbol, order_info.get("global_amount_spec"))
        except Exception as exc:
            return False, f"futures order lookup failed: {type(exc).__name__}: {exc}"
        if order is None:
            # A single NOT_FOUND can be an eventual-consistency miss while an
            # accepted hedge order is still open and has not created a position.
            # Position-flat evidence alone cannot prove that no pending short
            # order can fill after the Spot rollback.
            return False, (
                "exact futures client-order-ID lookup returned NOT_FOUND; "
                "absence is not proven because venue visibility may be delayed"
            )
        if not isinstance(order, dict) or not order.get("id"):
            return False, "futures order lookup returned a malformed order"
        returned_client_id = str(order.get("client_order_id") or order.get("clientOrderId") or "")
        if returned_client_id != client_order_id:
            return False, "futures order lookup returned a different client order id"
        status = str(order.get("status") or "").strip().lower()
        # "closed"/"filled" normally means execution completed, not a zero-fill
        # cancellation. Do not infer zero from a missing/null field: only an
        # explicit cancellation/rejection/expiry with an explicit zero fill can
        # prove that this exact client ID cannot create a later short position.
        if status not in {"canceled", "cancelled", "rejected", "expired"}:
            return False, (
                "futures hedge order is not an explicit no-execution terminal state "
                f"(status={status or 'unknown'})"
            )
        if "filled" not in order or order.get("filled") is None:
            return False, "futures hedge order omits explicit filled quantity"
        try:
            filled = float(order["filled"])
        except (TypeError, ValueError):
            return False, "futures hedge order has an invalid filled quantity"
        if not math.isfinite(filled) or filled < 0:
            return False, "futures hedge order has a non-finite/negative filled quantity"
        tolerance = max(1e-12, requested_quantity * 1e-8)
        if filled > tolerance:
            return False, f"futures hedge order has fills ({filled}); rollback is unsafe"
        if await self._hedge_may_be_open(
            pair_tag, global_symbol, error,
            expected_short_qty=float(order_info.get("hedged_short_qty", 0.0) or 0.0),
        ):
            return False, "futures position is non-flat or could not be verified"
        await self._resolve_zero_fill_hedge_intent(str(order_info.get("global_exchange") or ""), client_order_id)
        return True, "no hedge order/fill and futures position confirmed flat"

    async def _resolve_zero_fill_hedge_intent(self, exchange: str, client_order_id: str) -> None:
        """Close the durable submit intent after venue absence is independently proven."""
        global_stop = getattr(self, "global_stop", None)
        if global_stop is not None and client_order_id:
            try:
                await global_stop.mark_submit_rejected(
                    client_order_id, "hedge absent and futures position flat"
                )
            except Exception:
                logger.debug(
                    "[Hedge Reconciliation] could not mark submit attempt rejected for %s",
                    client_order_id,
                )
        registry = getattr(self, "order_registry", None)
        if registry is None or not exchange or not client_order_id:
            return
        record = await registry.find_by_client_id(exchange, client_order_id)
        if record is None:
            return
        record.status = "canceled"
        record.recovery_status = "MANAGED"
        await registry.register(record)
        await registry.clear_pending_recovery(record.local_order_id)

    async def _settle_rolled_back_entry_record(
        self, order_info: dict, rolled_back_qty: float
    ) -> None:
        """Retire the spot entry record after a terminal rollback sell settles it."""
        registry = getattr(self, "order_registry", None)
        if registry is None:
            return
        exchange = str(
            order_info.get("local_exchange")
            or getattr(self.config, "local_exchange_name", "")
            or ""
        ).lower()
        order_id = str(order_info.get("order_id") or "")
        client_id = str(order_info.get("client_order_id") or "")
        record = None
        if exchange and order_id:
            record = await registry.find_by_exchange_id(exchange, order_id)
        if record is None and exchange and client_id:
            record = await registry.find_by_client_id(exchange, client_id)
        if record is None:
            return
        record.hedged_quantity = max(
            float(record.hedged_quantity or 0.0),
            float(order_info.get("hedged_short_qty", 0.0) or 0.0) + rolled_back_qty,
        )
        record.status = "closed"
        await registry.register(record)
        await registry.retire(record)

    async def _release_unhedged_reserve(
        self,
        pair_tag: str,
        order_info: dict,
        unhedged_delta: float,
        price_idr: float,
        usdt_rate: float,
    ) -> None:
        """Releases the capital reserved for the spot leg that never got hedged."""
        if not hasattr(self.client, "unlock_funds"):
            return
        spot_cost = (unhedged_delta * price_idr) / usdt_rate if usdt_rate > 0 else 0.0
        self.client.unlock_funds(spot_cost, 0.0)
        try:
            balances = await self._get_balance_snapshot(
                pair_tag=pair_tag,
                symbol=order_info.get("symbol"),
                usdt_idr_rate=usdt_rate,
            )
            if balances is not None:
                await self.redis.set(BALANCES_KEY, json.dumps(balances))
        except Exception:
            logger.exception("failed to persist balances after hedge rollback")

    async def _rollback_hedge_failure(
        self,
        pair_tag: str,
        order_info: dict,
        unhedged_delta: float,
        price_idr: float,
        usdt_rate: float,
        error: Exception,
    ) -> None:
        """
        Emergency rollback when the global futures short cannot be opened.

        Without this the local spot coins bought by the maker order stay exposed
        to full directional risk. We market-sell the unhedged spot quantity back
        to quote and surface a CRITICAL event so the operator sees the loss.
        """
        symbol = order_info.get("symbol", "")
        logger.critical(
            f"[Hedge Rollback] Selling {unhedged_delta} {symbol} spot back to quote "
            f"after hedge failure on {pair_tag}"
        )

        # Timeout ambiguity guard: a hedge "failure" may be a timeout AFTER the
        # venue accepted the market sell. Rolling back the spot while the short
        # is actually open would leave the book net-short in the wrong direction.
        # Only proceed with the rollback when the venue confirms no open short.
        global_symbol = str(order_info.get("global_symbol", ""))
        try:
            confirmed_hedged_qty = float(order_info.get("hedged_short_qty", 0.0) or 0.0)
        except (TypeError, ValueError):
            confirmed_hedged_qty = float("nan")
        hedge_error_is_ambiguous = (
            not math.isfinite(confirmed_hedged_qty)
            or confirmed_hedged_qty < 0
            or await self._hedge_may_be_open(
                pair_tag, global_symbol, error, expected_short_qty=confirmed_hedged_qty,
            )
        )
        if hedge_error_is_ambiguous:
            self._mark_failed(
                pair_tag,
                "HEDGE_STATE_UNKNOWN",
                "hedge error is ambiguous and a futures short may be open; spot rollback blocked pending manual check",
                detail={
                    "unhedged_qty": unhedged_delta,
                    "symbol": symbol,
                    "global_symbol": global_symbol,
                    "hedge_error": str(error),
                },
            )
            event = {
                "event": "HEDGE_FAILED",
                "pair_key": pair_tag,
                "local_exchange": order_info.get("local_exchange"),
                "global_exchange": order_info.get("global_exchange"),
                "symbol": symbol,
                "qty": unhedged_delta,
                "entry_price_idr": price_idr,
                "exit_price_idr": 0.0,
                "rollback_succeeded": False,
                "reason": f"hedge state unknown, spot NOT rolled back: {error}",
                "rollback_error": None,
                "is_mock": getattr(self.config, "mock_mode", False),
                "timestamp_ms": int(time.time() * 1000),
            }
            await self.redis.publish(self.ARB_TRADE_EVENTS, json.dumps(event))
            self.supabase.event(
                "HEDGE_FAILED",
                pair_key=pair_tag,
                is_mock=bool(event.get("is_mock", False)),
                occurred_at_ms=event.get("timestamp_ms"),
                payload=event,
            )
            await self.publish_status()
            return

        emergency_order, emergency_error = await self._liquidate_unhedged_spot(
            pair_tag,
            symbol,
            unhedged_delta,
            order_info.get("local_amount_spec"),
            float(order_info.get("local_lot_size", 0.0)),
            local_exchange=str(order_info.get("local_exchange") or ""),
        )

        exit_price_idr = (
            helpers.extract_fill_price(emergency_order)
            if emergency_order is not None
            else 0.0
        )

        # Release reserved capital only after the exchange confirms a full,
        # terminal rollback fill. An ambiguous/partial sell must remain blocked.
        reservation_release_failed = False
        if emergency_error is None:
            order_info["rolled_back_qty"] = unhedged_delta
            await self._settle_rolled_back_entry_record(order_info, unhedged_delta)
            await self._release_unhedged_reserve(
                pair_tag, order_info, unhedged_delta, price_idr, usdt_rate
            )

            # A successful rollback releases the local-market claim only when
            # there was no confirmed futures short. If a short remains, this
            # rollback sold only the unhedged spot residual and the market is
            # still an active paired position.
            if (
                getattr(self, "global_stop", None) is not None
                and not getattr(self.config, "mock_mode", False)
                and confirmed_hedged_qty == 0.0
            ):
                try:
                    await self.global_stop.release_market_exposure_reservation(
                        pair_tag,
                        evidence={
                            "spot_flat": True,
                            "futures_flat": True,
                            "venue_verified": True,
                            "source": "VERIFIED_HEDGE_FAILURE_ROLLBACK",
                            "spot_entry_client_order_id": str(order_info.get("client_order_id") or ""),
                            "futures_hedge_client_order_id": str(
                                order_info.get("pending_hedge_client_order_id") or ""
                            ),
                            "spot_rollback_order_id": str((emergency_order or {}).get("id") or ""),
                            "rolled_back_qty": float(unhedged_delta),
                        },
                    )
                except Exception as release_error:
                    reservation_release_failed = True
                    logger.critical(
                        "[Hedge Rollback] %s: spot and futures were verified flat, but "
                        "durable market reservation release failed; claim remains blocking: %s",
                        pair_tag, release_error,
                        exc_info=True,
                    )
                    self._mark_failed(
                        pair_tag,
                        "MARKET_EXPOSURE_RESERVATION_RELEASE_FAILED",
                        "Rollback completed and venue exposure is flat, but the durable local-market claim "
                        "could not be released; new entry remains blocked pending reconciliation.",
                        detail={
                            "spot_entry_client_order_id": order_info.get("client_order_id"),
                            "rollback_order_id": (emergency_order or {}).get("id"),
                            "release_error": str(release_error),
                        },
                        state=PositionState.RECONCILIATION_REQUIRED,
                    )

        event = {
            "event": "HEDGE_FAILED",
            "pair_key": pair_tag,
            "local_exchange": order_info.get("local_exchange"),
            "global_exchange": order_info.get("global_exchange"),
            "symbol": symbol,
            "qty": unhedged_delta,
            "entry_price_idr": price_idr,
            "exit_price_idr": exit_price_idr,
            "rollback_succeeded": emergency_error is None,
            "reason": str(error),
            "rollback_error": str(emergency_error) if emergency_error else None,
            "is_mock": getattr(self.config, "mock_mode", False),
            "timestamp_ms": int(time.time() * 1000),
        }
        await self.redis.publish(self.ARB_TRADE_EVENTS, json.dumps(event))

        self.supabase.event(
            "HEDGE_FAILED",
            pair_key=pair_tag,
            is_mock=bool(event.get("is_mock", False)),
            occurred_at_ms=event.get("timestamp_ms"),
            payload=event,
        )

        if emergency_error is not None:
            self._mark_failed(
                pair_tag,
                "HEDGE_FAILED",
                f"hedge failed and spot rollback was not fully verified: {emergency_error}",
                detail={
                    "unhedged_qty": unhedged_delta,
                    "symbol": symbol,
                    "entry_price_idr": price_idr,
                    "hedge_error": str(error),
                },
            )
        else:
            if confirmed_hedged_qty > 1e-12:
                self.states[pair_tag] = PositionState.HEDGED_ACTIVE
            elif reservation_release_failed:
                self.states[pair_tag] = PositionState.RECONCILIATION_REQUIRED
            else:
                self.states[pair_tag] = PositionState.CLOSED
        await self.publish_status()
