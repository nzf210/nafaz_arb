"""Shared helpers: client order ids, tick rounding, retry, key builders."""

import asyncio
import hashlib
import logging
import math
from typing import Any, Awaitable, Callable, Optional, TypeVar

logger = logging.getLogger("executor.engine")

T = TypeVar("T")


ARB_TRADE_HISTORY_KEY = "arb:trade_history"
ARB_TRADE_HISTORY_MAX_LEN = 49  # ltrim keeps indices 0..49 → 50 entries

# Binance Cloud venues (e.g. Tokocrypto) validate client order ids against the
# broker id registered to the account: anything else is rejected with error
# 3703 "Invalid client ID". The value is issued per-account by the venue, so it
# cannot be hardcoded -- it must come from the exchange credentials
# (``options["broker_id"]`` in config.json or ``<EXCHANGE>_BROKER_ID`` in the
# environment). When it is unset the executor sends no client order id at all
# and lets ccxt mint a venue-native one from ``options["broker"]``, which the
# venue already trusts; a wrong guess is worse than no id, because a made-up
# prefix rejects every order.
DEFAULT_BINANCE_BROKER_PREFIX = ""

def _broker_prefix_for(exchange_id: str, exchange: Any = None) -> str:
    """Returns the registered broker prefix for a Binance Cloud venue, if any.

    Read from the exchange client's own ``options`` (populated from the
    exchange credentials by ``init_ccxt_exchange``), so the value travels with
    the account instead of being guessed in code.
    """
    if str(exchange_id or "").lower() != "tokocrypto":
        return ""
    options = getattr(exchange, "options", None)
    if isinstance(options, dict):
        configured = options.get("broker_id") or options.get("brokerId")
        if configured:
            return str(configured)
        broker = options.get("broker")
        if isinstance(broker, dict):
            market_type = broker.get("marketType") or broker.get("market_type")
            if market_type:
                return str(market_type)
    return DEFAULT_BINANCE_BROKER_PREFIX

def build_client_order_id(pair_tag: str, leg: str, seq: int) -> str:
    """
    Builds a venue-safe client order id: ``{pair}-{leg}-{seq}``.

    The id is deterministic for a given (pair, leg, sequence) so a retry of the
    same logical order is recognised as a duplicate by the venue instead of
    double-filling. Kept to lowercase alphanumerics and dashes because Binance,
    OKX and Indodax each accept a different, partly overlapping character set.

    This is the durable logical ID (up to 36 characters). Venue adapters map it
    deterministically to stricter wire formats when needed: Tokocrypto applies
    its broker-aware hash and OKX uses a 32-character alphanumeric hash.
    """
    clean_pair = "".join(c if c.isalnum() else "-" for c in pair_tag.lower()).strip("-")
    clean_leg = "".join(c if c.isalnum() else "-" for c in leg.lower()).strip("-")
    suffix = f"-{clean_leg}-{seq}"
    max_pair_length = 36 - len(suffix)
    if max_pair_length < 1:
        raise ValueError("client order ID leg and sequence exceed the 36-character limit")

    if len(clean_pair) > max_pair_length:
        pair_hash = hashlib.sha256(pair_tag.lower().encode("utf-8")).hexdigest()[:8]
        visible_length = max_pair_length - len(pair_hash) - 1
        if visible_length < 1:
            clean_pair = pair_hash[:max_pair_length]
        else:
            clean_pair = f"{clean_pair[:visible_length].rstrip('-')}-{pair_hash}"
    return f"{clean_pair}{suffix}"


class HedgeSlippageExceeded(Exception):
    """Raised when the futures ask moved past the allowed entry slippage."""


class RetryExhausted(Exception):
    """Raised by retry_with_backoff when every attempt failed."""

    def __init__(self, attempts: int, last_error: Exception):
        super().__init__(f"all {attempts} attempts failed: {last_error}")
        self.attempts = attempts
        self.last_error = last_error


def is_ambiguous_http_503(exc: Exception) -> bool:
    """True when a server-side HTTP 503 makes a completed POST outcome ambiguous."""
    code = str(getattr(exc, "code", "") or "").strip().lower()
    status = str(
        getattr(exc, "status", None)
        or getattr(exc, "http_status", None)
        or ""
    ).strip()
    if code in {"http_503", "503"} or status == "503":
        return True
    error_text = str(exc).lower()
    return any(
        marker in error_text
        for marker in (
            "http_503", "http 503", "status code 503",
            "503 service unavailable", "503 too many requests",
        )
    )


def is_explicit_rate_limit_rejection(exc: Exception) -> bool:
    """True only for an explicit venue rejection (HTTP 429 / known 429 code).

    A 503 remains ambiguous even when a proxy/WAF body says "Too Many Requests":
    after an order POST, that text alone cannot prove the venue did not accept it.
    """
    error_name = type(exc).__name__.lower()
    error_text = str(exc).lower()
    if is_ambiguous_http_503(exc):
        return False
    if error_name == "ratelimitexceeded":
        return True
    if error_name == "indodaxratelimiterror":
        code = str(getattr(exc, "code", "") or "").lower()
        return code in {"http_429", "429"}
    return (
        "http_429" in error_text
        or "status code 429" in error_text
        or "429 too many requests" in error_text
        or 'code":1008' in error_text
        or "code: 1008" in error_text
    )

def is_trading_permission_denied(exc: Exception) -> bool:
    """True when the venue rejects the *key*, not the order.

    OKX 50123 ("This API Key does not have trading permission for the Crypto")
    and 50101 are account/key-level refusals: every future order on that venue
    fails identically, so the venue must stop receiving new entries instead of
    being retried. Retrying cannot succeed and each attempt risks leaving a
    spot leg unhedged.
    """
    error_text = str(exc).lower()
    return any(
        marker in error_text
        for marker in (
            '"code":"50123"', "code: 50123", "does not have trading permission",
            '"code":"50101"', "code: 50101",
            '"code":6002', '"code":"6002"', "code: 6002",
            "position-opening has been restricted",
            "position opening has been restricted",
            "trading has been restricted",
            "account is restricted",
            "api key does not have trading permission",
            "apikey does not match current environment",
            "invalid api key", "api key is invalid",
            "insufficient permission", "no permission to trade",
        )
    )


def is_transient_settlement_error(exc: Exception) -> bool:
    """True only for explicit venue business rejections caused by settlement lag.

    Tokocrypto 2206 / 989012 and the matching-engine balance messages are
    definitive order rejections: the venue has stated that this order was not
    accepted. Generic internal errors, 5xx/service-unavailable responses,
    timeouts and transport resets are ambiguous after POST and must never be
    retried as a fresh create-order attempt.
    """
    error_text = str(exc).lower()
    return any(
        marker in error_text
        for marker in (
            "insufficient available balance",
            '"code":2206', "code: 2206",
            '"code":"989012"', "code: 989012",
            "insufficient in the matching engine",
            "balance is insufficient or potential overflow",
        )
    )


async def retry_with_backoff(
    fn: Callable[[], Awaitable[T]],
    max_retries: int = 3,
    base_delay: float = 0.5,
    label: str = "operation",
    retry_if: Optional[Callable[[Exception], bool]] = None,
) -> T:
    """
    Calls an async callable, retrying with exponential backoff (base_delay * 2^n).

    ``max_retries`` counts retries *after* the initial attempt, so the callable is
    invoked at most ``max_retries + 1`` times. Raises RetryExhausted carrying the
    last error once every attempt has failed.
    """
    attempts = max(1, max_retries + 1)
    last_error: Optional[Exception] = None
    for attempt in range(1, attempts + 1):
        try:
            return await fn()
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            logger.warning(f"[Retry] {label} attempt {attempt}/{attempts} failed: {exc}")
            if attempt < attempts:
                if retry_if is not None and not retry_if(exc):
                    raise RetryExhausted(attempt, last_error) from exc
                await asyncio.sleep(base_delay * (2 ** (attempt - 1)))
    raise RetryExhausted(attempts, last_error) from last_error

def clean_pair_key(local_ex: str, symbol: str) -> str:
    """Matches Golang CleanPairKey format: {local_ex}:{clean_symbol}"""
    clean_ex = local_ex.lower().strip()
    clean_sym = symbol.lower().strip().replace("/", "_").replace("-", "_")
    return f"{clean_ex}:{clean_sym}"


def round_to_tick(price: float, tick_size: float) -> float:
    """Rounds price to nearest local tick size."""
    if tick_size <= 0:
        return price
    return round(price / tick_size) * tick_size


def ceil_to_tick(price: float, tick_size: float) -> float:
    """Rounds price UP (ceiling) to local tick size to prevent selling below target/break-even."""
    if tick_size <= 0:
        return price
    return math.ceil(round(price / tick_size, 9)) * tick_size


def floor_to_tick(price: float, tick_size: float) -> float:
    """Rounds price DOWN (floor) to local tick size to prevent buying above target."""
    if tick_size <= 0:
        return price
    return math.floor(round(price / tick_size, 9)) * tick_size

BALANCES_KEY = "arb:balances"
PENDING_ENTRY_KEY_PREFIX = "arb:pending_entry:"

# --- Universal order registry keys -------------------------------------------
# Redis is the fast, restart-surviving cache; Supabase is the durable record.
# Every key here must be reconstructible after a Redis flush by rebuilding from
# the exchange (see UniversalOrderRegistry.startup_recovery).
ORDER_RECORD_KEY_PREFIX = "arb:order:"            # -> order registry JSON by local id
ORDER_RECOVERY_INDEX_KEY = "arb:order_recovery_idx"  # hash: local_id -> "1"
ORDER_BY_EXCHANGE_ID_KEY = "arb:order_xid"        # hash: "{exchange}:{exchange_order_id}" -> local_id
ORDER_BY_CLIENT_ID_KEY = "arb:order_cid"          # hash: "{exchange}:{client_order_id}" -> local_id
ORDER_PENDING_RECOVERY_KEY = "arb:order_pending_recovery"  # hash: local_id -> reason
ORPHAN_ORDER_KEY_PREFIX = "arb:orphan_order:"     # -> orphan registry JSON
ORPHAN_INDEX_KEY = "arb:orphan_idx"               # hash: orphan_id -> "1"

def order_record_key(local_order_id: str) -> str:
    return ORDER_RECORD_KEY_PREFIX + local_order_id

def orphan_order_key(orphan_id: str) -> str:
    return ORPHAN_ORDER_KEY_PREFIX + orphan_id

def order_xid_field(exchange: str, exchange_order_id: str) -> str:
    """Idempotency key for an exchange order id, scoped per venue.

    The same numeric id is reused across venues (indodax 301 and okx 301 are
    different orders), so the venue must be part of the field name.
    """
    return f"{str(exchange or '').lower()}:{exchange_order_id}"

def order_cid_field(exchange: str, client_order_id: str) -> str:
    return f"{str(exchange or '').lower()}:{client_order_id}"


# Last-resort IDR<->USDT rate for bookkeeping when no live rate is available.
FALLBACK_USDT_IDR_RATE = 16000.0

# A live price snapshot older than this is stale and must not drive exit
# pegging or floating-PnL decisions.
LIVE_PRICE_STALE_MS = 120_000


def snapshot_is_stale(snapshot: dict) -> bool:
    """True when a live-price snapshot is missing or older than LIVE_PRICE_STALE_MS."""
    import time as _time

    ts = float(snapshot.get("timestamp_ms") or snapshot.get("updated_at_ms") or 0)
    if ts <= 0:
        return True
    return (int(_time.time() * 1000) - ts) > LIVE_PRICE_STALE_MS


def extract_fill_price(order: dict, *fallbacks: float) -> float:
    """Returns the first positive price from the order payload or the given fallbacks."""
    for key in ("average", "price", "fillPrice"):
        try:
            value = float(order.get(key) or 0.0)
        except (TypeError, ValueError):
            value = 0.0
        if value > 0:
            return value
    for fallback in fallbacks:
        if fallback and fallback > 0:
            return float(fallback)
    return 0.0


_KNOWN_VENUE_PREFIXES = {
    "toko", "tokocrypto", "indodax", "okx", "mexc", "mexc_spot",
    "binance", "bybit", "gate", "bitget", "kucoin",
}


def strip_venue_prefix(symbol: str) -> str:
    """Drop a scanner venue tag ('toko:SPX_IDR' -> 'SPX_IDR')."""
    raw_id = str(symbol or "").strip()
    if ":" in raw_id:
        prefix, remainder = raw_id.split(":", 1)
        if prefix.strip().lower() in _KNOWN_VENUE_PREFIXES:
            return remainder.strip()
    return raw_id


def split_symbol_parts(symbol: str) -> tuple[str, str]:
    """Split a venue/scanner symbol into (base, quote) after stripping venue prefix and settle suffix."""
    cleaned = strip_venue_prefix(symbol).upper().split(":", 1)[0].strip()
    if not cleaned:
        return "", ""
    for separator in ("/", "-", "_"):
        if separator in cleaned:
            base, _, quote = cleaned.partition(separator)
            return base.strip(), quote.strip()
    for quote in ("USDT", "USDC", "IDR", "BIDR", "BTC", "ETH"):
        if cleaned.endswith(quote) and len(cleaned) > len(quote):
            return cleaned[: -len(quote)].strip(), quote
    return "", ""


def extract_base_asset(symbol: str, explicit_base: str = "") -> str:
    """Return canonical uppercase base asset ('toko:SPX_IDR' -> 'SPX')."""
    if explicit_base and str(explicit_base).strip():
        return strip_venue_prefix(str(explicit_base)).upper().split(":", 1)[0].strip()
    base, _ = split_symbol_parts(symbol)
    return base


def normalize_quote_asset(quote: str) -> str:
    """Canonical quote asset code for market concurrency gating."""
    q = str(quote or "").strip().lower()
    if q in ("idr", "bidr"):
        return "idr"
    if q in ("usdt", "usdc"):
        return "usdt"
    return q


def resolve_local_market_identity(
    symbol: str, explicit_base: str = "", explicit_quote: str = ""
) -> Optional[tuple[str, str]]:
    """Resolve a local market only when symbol and explicit metadata agree.

    Entry de-duplication must not trust a stale base/quote field over the
    exchange symbol: doing so can classify an ETH/IDR order as BTC/IDR and
    bypass the same-market admission guard. Return None for incomplete or
    contradictory identity so callers can reject new exposure.
    """
    symbol_base, symbol_quote = split_symbol_parts(symbol)
    metadata_base = extract_base_asset("", explicit_base)
    metadata_quote = normalize_quote_asset(explicit_quote)
    parsed_quote = normalize_quote_asset(symbol_quote)

    if symbol_base and metadata_base and symbol_base != metadata_base:
        return None
    if parsed_quote and metadata_quote and parsed_quote != metadata_quote:
        return None

    base = symbol_base or metadata_base
    quote = parsed_quote or metadata_quote
    if not base or not quote:
        return None
    return base, quote


def parse_pair_tag_local_market(pair_tag: str) -> tuple[str, str, str]:
    """Parse (local_exchange, base_asset, normalized_quote) from pair_tag.

    pair_tag format: {local_exchange}:{local_symbol}__{global_exchange}:{global_symbol}
    Returns (local_exchange, base_asset, normalized_quote) in lowercase/uppercase/lowercase.
    """
    if not pair_tag or "__" not in pair_tag:
        return "", "", ""
    local_part = pair_tag.split("__", 1)[0].strip()
    if ":" not in local_part:
        return "", "", ""
    local_exchange, local_symbol = local_part.split(":", 1)
    local_exchange = local_exchange.strip().lower()
    base, quote = split_symbol_parts(local_symbol)
    return local_exchange, base.strip().upper(), normalize_quote_asset(quote)


