"""
End-to-End tests for Hummingbot PERPETUAL connectors: what spot exchanges don't
have — funding, leverage, position mode, margin and positions.

They run on every enabled exchange whose connector is a derivative
(e.g. TEST_COINDCX_PERPETUAL=true), with their own connector session; the
generic tests 01-06 and 09 of test_connector_e2e.py run on it as well.

Tests covered (FREE = its orders never fill, costs nothing; PAID = opens and
closes a position at the market, costs real money):
  11. Funding info         FREE  mark price near the book, next funding time, rate; cache vs REST
  12. Leverage             FREE  the configured leverage is accepted, 1000x refused
  13. Position mode        FREE  one-way accepted; hedge refused when unsupported, mode unchanged
  14. Resting buy margin   FREE  a resting buy locks about value ÷ leverage; cancelling releases it
  15. Short with no coins  FREE  a resting sell opens a short with no coin held, margin only
  16. Close with no pos.   FREE  close-only limit and market orders open nothing
  17. Start-up state       FREE  positions and balance cache match REST; no position on the pair
  18. Long round trip      PAID  open, position (size, side, entry, leverage, via the user stream), close, PnL
  19. Short round trip     PAID  the same, short
  20. Fills vs REST        PAID  18-19's fills: open/close marked, fee in the collateral token, REST agrees
  21. Partial close        PAID  open two sizes, close one, one left, close it

Every order opens or closes a position (position_action), sized by margin: the
fixture sets {KEY}_LEVERAGE (default 5x) on the pair first. A pair the account
already holds a position on is refused, because the safety net closes any
position on the pair when a test or the session ends.

Free run:   pytest test/e2e_tests/test_perpetual_e2e.py -v
Paid run:   pytest test/e2e_tests/test_perpetual_e2e.py -v --paid
"""

import asyncio
import math
import time
from decimal import Decimal
from test.e2e_tests.test_connector_e2e import (
    _MARGIN_RELEASE_WAIT,
    _MARGIN_SETTLE_DELAY,
    CONFIGURED_EXCHANGES,
    ConnectorWrapper,
    _capture_fills,
    _pct_diff,
    _rejection_msg,
    assert_sufficient_balance,
    cancel_order,
    collateral_token,
    crossing_price,
    ensure_order_cancelled,
    ensure_order_closed,
    flatten_position,
    get_mid_price,
    margin_for,
    open_connector,
    place_order,
    poll_available,
    position_on_pair,
    refresh_balances,
    refresh_positions,
    refresh_positions_until,
    refresh_settled_positions,
    verify_personal_trades_cache,
    wait_for_order_open,
    wait_until_not_active,
)
from typing import List, Optional, Tuple

import pytest
import pytest_asyncio

from hummingbot.core.data_type.common import OrderType, PositionAction, PositionMode, PositionSide, TradeType
from hummingbot.core.event.event_listener import EventListener
from hummingbot.core.event.events import AccountEvent, OrderFilledEvent

# Margin a resting order locks may differ from value ÷ leverage by fees and the
# venue's own conversion rate (CoinDCX INR margin): accept half to one and a half.
_MARGIN_RATIO_RANGE = (Decimal("0.5"), Decimal("1.5"))
# What is still locked after a cancel, as a share of what the order locked: the
# check passes at a tenth, but waits (up to _MARGIN_RELEASE_WAIT) for a hundredth.
_RELEASE_TOLERANCE = Decimal("0.1")
_FULLY_RELEASED = Decimal("0.01")
# Funding settles at least every 8 hours on the exchanges this covers.
_MAX_FUNDING_INTERVAL = 8 * 3600
_POSITION_STREAM_WAIT = 15
# How far the wallet may move from the fills' PnL, as a share of the position's value.
# A round trip's fees are about 0.09-0.12% of it, so the tight limit catches missing
# fees and still leaves room for rounding (WazirX keeps fees and the wallet in paise).
# A wallet in another currency is priced at a rate that moves: allow more.
_PNL_TOLERANCE = Decimal("0.0005")
_PNL_TOLERANCE_CONVERTED = Decimal("0.003")
# The least it allows, by wallet token. None in USD: Delta's wallet has 8 decimals, and its
# smallest positions pay less than 0.02 in fees, so missing fees would pass.
_PNL_TOLERANCE_FLOOR = {"USD": Decimal("0")}
_DEFAULT_PNL_TOLERANCE_FLOOR = Decimal("0.02")
# Test 12's leverage that every exchange must refuse.
_ABSURD_LEVERAGE = 1000


# ─── Helpers ──────────────────────────────────────────────────────────────────


class _EventCollector(EventListener):
    """Keeps every event it is given (hold a reference: PubSub listeners are weak)."""

    def __init__(self) -> None:
        super().__init__()
        self.events: list = []

    def __call__(self, event) -> None:
        self.events.append(event)


def _fills_for(cx: ConnectorWrapper, client_id: str) -> List[OrderFilledEvent]:
    return [f for f in cx.collected_fills if getattr(f, "order_id", None) == client_id]


def _filled(fills: List[OrderFilledEvent]) -> Decimal:
    return sum((f.amount for f in fills), Decimal("0"))


def _average_price(fills: List[OrderFilledEvent]) -> Decimal:
    amount = _filled(fills)
    return sum((f.amount * f.price for f in fills), Decimal("0")) / amount if amount else Decimal("0")


async def _wait_for_fill(cx: ConnectorWrapper, client_id: str, amount: Decimal,
                         timeout: Optional[int] = None) -> List[OrderFilledEvent]:
    """Wait until the order's fills add up to `amount`, reading its trades from REST as it goes."""
    deadline = time.monotonic() + (timeout or cx.order_wait + 20)
    while time.monotonic() < deadline:
        fills = _fills_for(cx, client_id)
        if _filled(fills) >= amount:
            return fills
        if cx._failure_collector.has_failed(client_id):
            break
        await _capture_fills(cx, client_id, attempts=1)
        await asyncio.sleep(1.5)
    return _fills_for(cx, client_id)


async def _tracked_order(cx: ConnectorWrapper, client_id: str, timeout: float = 5.0):
    """The InFlightOrder for client_id, kept even after it fills (test 20 reads its trades later)."""
    tracker = cx.connector._order_tracker
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        order = tracker.fetch_order(client_order_id=client_id)
        if order is not None:
            return order
        await asyncio.sleep(0.1)
    return None


def _why_not_filled(cx: ConnectorWrapper, client_id: str) -> str:
    if cx._failure_collector.has_failed(client_id):
        return f"rejected: {cx._failure_collector.reason(client_id)}"
    order = cx.connector._order_tracker.fetch_order(client_order_id=client_id)
    return f"state {order.current_state.name}" if order is not None else "the order is not tracked"


def _fee_in(fill: OrderFilledEvent, token: str) -> Decimal:
    """The fill's fee in `token` (flat fees, else the percent fee on the fill's value)."""
    fee = fill.trade_fee
    flat = [fee_amount.amount for fee_amount in fee.flat_fees if fee_amount.token == token]
    if flat:
        return sum(flat, Decimal("0"))
    if fee.percent and fee.percent_token in (None, token):
        return fee.percent * fill.amount * fill.price
    return Decimal("0")


def _fee_tokens(fill: OrderFilledEvent) -> set:
    fee = fill.trade_fee
    tokens = {fee_amount.token for fee_amount in fee.flat_fees if fee_amount.amount}
    if fee.percent and fee.percent_token:
        tokens.add(fee.percent_token)
    return tokens


async def _require_flat(cx: ConnectorWrapper) -> None:
    """Start from no position on the pair: close one an earlier test left, or fail."""
    if not await flatten_position(cx, "left open before this test"):
        pytest.fail(f"[{cx.cfg.connector_name}] a {cx.cfg.trading_pair} position is open and could not be "
                    f"closed. Close it on the exchange before running the tests again.")


async def _wait_for_streamed_position(cx: ConnectorWrapper, side: PositionSide,
                                      amount: Decimal, exact: bool = False) -> Tuple[bool, float]:
    """
    Wait for a position of at least `amount` (exactly that, with exact=True) to
    reach the cache WITHOUT reading positions from REST: with no Clock, only the
    user stream can put it there.
    """
    start = time.monotonic()
    while time.monotonic() - start < _POSITION_STREAM_WAIT:
        position = position_on_pair(cx)
        if position is not None and position.position_side == side:
            size = abs(position.amount)
            if size == amount if exact else size >= amount:
                return True, time.monotonic() - start
        await asyncio.sleep(0.5)
    return False, time.monotonic() - start


def _positions_snapshot(connector) -> dict:
    return {key: (p.position_side.name, p.amount, p.entry_price)
            for key, p in connector.account_positions.items() if p.amount != 0}


async def _max_leverage(cx: ConnectorWrapper) -> Optional[int]:
    """The pair's maximum leverage when the connector keeps instrument details (CoinDCX does)."""
    instruments = getattr(cx.connector, "_instruments", None)
    if not instruments:
        return None
    symbol = await cx.connector.exchange_symbol_associated_to_pair(trading_pair=cx.cfg.trading_pair)
    details = instruments.get(symbol) or {}
    for key in ("max_leverage_long", "max_leverage"):
        if details.get(key):
            return int(Decimal(str(details[key])))
    return None


async def _resting_order_locks_margin(cx: ConnectorWrapper, side: TradeType) -> None:
    """Tests 14 and 15: a resting order that opens a position locks margin; cancelling releases it."""
    offset = cx.cfg.buy_price_offset if side == TradeType.BUY else cx.cfg.sell_price_offset
    price = round(get_mid_price(cx) * Decimal(str(offset)), 8)
    amount = cx.cfg.limit_buy_amount
    cx.log_value("order", f"{side.name} {amount} @ {price} (mid × {offset}), opens a position")

    await assert_sufficient_balance(cx, side, amount, price)  # re-reads balances; skips when short
    token = collateral_token(cx, side)
    before = cx.connector.get_available_balance(token)
    expected = margin_for(cx, amount, price)
    cx.log_value("available_before", f"{before} {token}")
    cx.log_value("expected_lock", f"{expected:.6f} {token} (value ÷ {cx.cfg.leverage}x)")

    client_id = place_order(cx, side, amount, price, PositionAction.OPEN)
    try:
        order = await wait_for_order_open(cx, client_id)
        cx.log_check("order acknowledged", actual=order is not None, expected=True)
        assert order is not None, _rejection_msg(cx, client_id, cx.order_wait)

        low, high = _MARGIN_RATIO_RANGE
        after, _ = await poll_available(cx, token, lambda a: before - a >= expected * low, timeout=20)
        locked = before - after
        ratio = locked / expected
        cx.log_check("margin_locked", actual=f"{locked:.6f} {token} ({ratio:.3f} × value ÷ leverage)",
                     expected=f"{low}-{high} × {expected:.6f}")
        assert low <= ratio <= high, (
            f"[{cx.cfg.connector_name}] A resting {side.name} of {amount} @ {price} locked {locked:.6f} {token}; "
            f"value ÷ {cx.cfg.leverage}x leverage is {expected:.6f}. Either the order did not lock margin, "
            f"or the leverage on the exchange is not {cx.cfg.leverage}x.")

        cancel_order(cx, client_id)
        gone = await wait_until_not_active(cx, client_id)
        assert gone, f"[{cx.cfg.connector_name}] order {client_id} still active after cancel"
        # Wait for all of it (CoinDCX gives it back late), so the log shows how long that takes.
        released, waited = await poll_available(cx, token, lambda a: before - a <= expected * _FULLY_RELEASED)
        still_locked = before - released
        cx.log_check("margin_released_after_cancel", actual=f"{still_locked:.6f} {token} still locked",
                     expected=f"<= {expected * _RELEASE_TOLERANCE:.6f}", note=f"after {waited:.0f}s")
        assert still_locked <= expected * _RELEASE_TOLERANCE, (
            f"[{cx.cfg.connector_name}] {still_locked:.6f} {token} of the cancelled order's margin was not "
            f"given back within {waited:.0f} s.")

        await refresh_settled_positions(cx)
        cx.log_check("no_position_after_cancel", actual=position_on_pair(cx), expected=None)
        assert position_on_pair(cx) is None, "the resting order opened a position: it must have filled"
    finally:
        await ensure_order_closed(cx, client_id)


async def _open_and_close(cx: ConnectorWrapper, side: TradeType, label: str) -> None:
    """Tests 18 and 19: open a position at the market, check it, close it, check the PnL."""
    name = cx.cfg.connector_name
    amount = cx.cfg.limit_sell_amount
    position_side = PositionSide.LONG if side == TradeType.BUY else PositionSide.SHORT
    close_side = TradeType.SELL if side == TradeType.BUY else TradeType.BUY
    await _require_flat(cx)

    open_price = crossing_price(cx, side)
    await assert_sufficient_balance(cx, side, amount, open_price)
    token = collateral_token(cx, side)
    wallet_before = cx.connector.get_balance(token)
    cx.log_value("wallet_before", f"{wallet_before} {token}")

    cx.log_value("open", f"{side.name} {amount} @ limit {open_price} (1% through the book)")
    open_id = place_order(cx, side, amount, open_price, PositionAction.OPEN)
    close_id: Optional[str] = None
    try:
        open_order = await _tracked_order(cx, open_id)
        open_fills = await _wait_for_fill(cx, open_id, amount)
        opened = _filled(open_fills)
        cx.log_check("open_filled", actual=opened, expected=amount)
        assert opened >= amount, f"[{name}] the opening {side.name} did not fill: {_why_not_filled(cx, open_id)}"
        cx.filled_orders.append((open_order, PositionAction.OPEN))
        open_average = _average_price(open_fills)

        # The user stream first: nothing has read positions from REST since the order.
        streamed, waited = await _wait_for_streamed_position(cx, position_side, opened)
        cx.log_check("position_via_user_stream", actual=f"{streamed} after {waited:.1f}s",
                     expected=f"True within {_POSITION_STREAM_WAIT}s")

        position = await refresh_positions_until(cx, opened)
        cx.log_value("position_from_REST", position)
        assert position is not None, f"[{name}] REST shows no {cx.cfg.trading_pair} position after the fill"
        cx.log_check("position_side", actual=position.position_side.name, expected=position_side.name)
        assert position.position_side == position_side
        cx.log_check("position_amount", actual=abs(position.amount), expected=opened)
        assert abs(position.amount) == opened, f"position {position.amount}, filled {opened}"
        entry_diff = _pct_diff(position.entry_price, open_average)
        cx.log_check("entry_price", actual=position.entry_price, expected=f"≈ {open_average:.8f} (fill average)",
                     note=f"diff={entry_diff:.4f}%")
        assert entry_diff <= Decimal("0.5"), "entry price far from the average fill price"
        cx.log_check("leverage", actual=position.leverage, expected=cx.cfg.leverage)
        assert Decimal(str(position.leverage)) == Decimal(cx.cfg.leverage), (
            f"position leverage {position.leverage}, but {cx.cfg.leverage}x was set before the order")
        cx.log_value("unrealized_pnl", position.unrealized_pnl)
        assert math.isfinite(position.unrealized_pnl)

        await asyncio.sleep(_MARGIN_SETTLE_DELAY)
        close_price = crossing_price(cx, close_side)
        cx.log_value("close", f"{close_side.name} {opened} @ limit {close_price}, close-only")
        close_id = place_order(cx, close_side, opened, close_price, PositionAction.CLOSE)
        close_order = await _tracked_order(cx, close_id)
        close_fills = await _wait_for_fill(cx, close_id, opened)
        closed = _filled(close_fills)
        cx.log_check("close_filled", actual=closed, expected=opened)
        assert closed >= opened, f"[{name}] the close did not fill: {_why_not_filled(cx, close_id)}"
        cx.filled_orders.append((close_order, PositionAction.CLOSE))

        await refresh_positions_until(cx, Decimal("0"))
        cx.log_check("position_after_close", actual=position_on_pair(cx), expected=None)
        assert position_on_pair(cx) is None, f"[{name}] the position is still open after the close"

        close_average = _average_price(close_fills)
        direction = 1 if side == TradeType.BUY else -1
        gross = (close_average - open_average) * opened * direction
        fees = sum((_fee_in(f, token) for f in open_fills + close_fills), Decimal("0"))
        pnl = gross - fees
        notional = opened * open_average
        share = _PNL_TOLERANCE_CONVERTED if cx.cfg.margin_currency else _PNL_TOLERANCE
        tolerance = max(_PNL_TOLERANCE_FLOOR.get(token, _DEFAULT_PNL_TOLERANCE_FLOOR), notional * share)
        # The exchange gives the position's margin back late (CoinDCX): wait for it.
        start = time.monotonic()
        while True:
            await refresh_balances(cx)
            wallet_after = cx.connector.get_balance(token)
            waited = time.monotonic() - start
            if abs(wallet_after - wallet_before - pnl) <= tolerance or waited >= _MARGIN_RELEASE_WAIT:
                break
            await asyncio.sleep(2)
        change = wallet_after - wallet_before
        cx.log_value("fills", f"open avg {open_average:.8f}, close avg {close_average:.8f}, "
                              f"gross {gross:.6f}, fees {fees:.6f} {token}")
        cx.log_check("wallet_change_vs_realised_pnl", actual=f"{change:.6f} {token}",
                     expected=f"{pnl:.6f} ± {tolerance:.6f}",
                     note=f"off by {change - pnl:.6f}, after {waited:.0f}s")
        assert abs(change - pnl) <= tolerance, (
            f"[{name}] the wallet moved by {change:.6f} {token}, but the fills make a PnL of {pnl:.6f} "
            f"(gross {gross:.6f} - fees {fees:.6f}).")

        assert streamed, (
            f"[{name}] the position reached the cache only by a REST read, not over the user stream within "
            f"{_POSITION_STREAM_WAIT}s: the connector's position updates from the stream are not arriving.")
        cx.log_pass(label)
    finally:
        await ensure_order_cancelled(cx, open_id)
        await ensure_order_cancelled(cx, close_id)
        await flatten_position(cx, f"{label} cleanup")


# ─── Fixture ──────────────────────────────────────────────────────────────────

_PERPETUAL_EXCHANGES = [cfg for cfg in CONFIGURED_EXCHANGES if cfg.is_perpetual]


@pytest_asyncio.fixture(scope="module", params=_PERPETUAL_EXCHANGES or [None],
                        ids=lambda cfg: cfg.connector_name if cfg else "no-perpetual-exchange")
async def cx(request) -> ConnectorWrapper:
    """One connector session per enabled perpetual exchange (see open_connector)."""
    cfg = request.param
    if cfg is None:
        pytest.skip("No perpetual exchange enabled. Set e.g. TEST_COINDCX_PERPETUAL=true in .env "
                    "(see .env.example) to run tests 11-21.")
    async with open_connector(request, cfg) as wrapper:
        yield wrapper


# ─── Test suite ───────────────────────────────────────────────────────────────


@pytest.mark.asyncio(loop_scope="module")
class TestPerpetualE2E:
    """Perpetual-only E2E tests. Log file: test/e2e_tests/logs/"""

    # ── 11. Funding info ───────────────────────────────────────────────────────

    @pytest.mark.free
    async def test_11_funding_info_matches_rest(self, cx: ConnectorWrapper):
        cx.log_section("TEST_11: funding_info")
        pair = cx.cfg.trading_pair
        info = cx.connector.get_funding_info(pair)
        mid = get_mid_price(cx)
        now = time.time()
        cx.log_value("funding_info (cache)", info)
        cx.log_value("order_book_mid", mid)

        mark_diff = _pct_diff(info.mark_price, mid)
        cx.log_check("mark_price near the book mid", actual=info.mark_price, expected=f"≈ {mid}",
                     note=f"diff={mark_diff:.4f}%  threshold 1%")
        assert info.mark_price > 0 and mark_diff <= 1, "mark price far from the order book"
        index_diff = _pct_diff(info.index_price, info.mark_price)
        cx.log_check("index_price near mark", actual=info.index_price, expected=f"≈ {info.mark_price}",
                     note=f"diff={index_diff:.4f}%")
        assert info.index_price > 0 and index_diff <= 1, "index price far from the mark price"

        next_ts = int(info.next_funding_utc_timestamp)
        cx.log_check("next_funding_time", actual=time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(next_ts)),
                     expected=f"in the next {_MAX_FUNDING_INTERVAL // 3600} h, on the hour",
                     note=f"in {(next_ts - now) / 3600:.2f} h")
        assert now < next_ts <= now + _MAX_FUNDING_INTERVAL + 60, "next funding time not in the next 8 hours"
        assert next_ts % 3600 == 0, "next funding time is not on the hour"
        cx.log_check("funding_rate", actual=info.rate, expected="|rate| < 1% per interval")
        assert abs(info.rate) < Decimal("0.01"), "implausible funding rate"

        rest = await cx.connector._orderbook_ds.get_funding_info(pair)
        cx.log_value("funding_info (REST)", rest)
        rest_mark_diff = _pct_diff(info.mark_price, rest.mark_price)
        cx.log_check("mark_price cache vs REST", actual=f"cache={info.mark_price} REST={rest.mark_price}",
                     expected="diff <= 0.5%", note=f"diff={rest_mark_diff:.4f}%")
        assert rest_mark_diff <= Decimal("0.5"), "cached mark price is stale"
        cx.log_check("rate cache vs REST", actual=f"cache={info.rate} REST={rest.rate}", expected="within 0.0005")
        assert abs(info.rate - rest.rate) <= Decimal("0.0005"), "cached funding rate is stale"
        cx.log_check("next_funding cache vs REST", actual=f"cache={next_ts} REST={rest.next_funding_utc_timestamp}",
                     expected="equal")
        assert int(rest.next_funding_utc_timestamp) == next_ts
        cx.log_pass("TEST_11")

    # ── 12. Leverage ───────────────────────────────────────────────────────────

    @pytest.mark.free
    async def test_12_leverage_set_and_refused(self, cx: ConnectorWrapper):
        cx.log_section("TEST_12: leverage")
        connector, pair, leverage = cx.connector, cx.cfg.trading_pair, cx.cfg.leverage

        ok, reason = await connector._set_trading_pair_leverage(pair, leverage)
        cx.log_check(f"set {leverage}x", actual=ok, expected=True, note=reason or "")
        assert ok, f"[{cx.cfg.connector_name}] {leverage}x refused on {pair}: {reason}"

        # The published maximum is for information only: CoinDCX's limit depends on the
        # position size, and it accepted 21x on TRX-USDT (published 20x; flat limit 30x).
        maximum = await _max_leverage(cx)
        cx.log_value("published_max_leverage", maximum if maximum else "not published")
        too_high = _ABSURD_LEVERAGE
        try:
            ok, reason = await connector._set_trading_pair_leverage(pair, too_high)
            cx.log_check(f"set {too_high}x (above any exchange's limit)", actual=ok, expected=False,
                         note=reason or "")
            assert not ok, f"[{cx.cfg.connector_name}] the exchange accepted {too_high}x leverage on {pair}"
            # What the public set_leverage() runs: a refusal must leave the leverage as it was.
            await connector._execute_set_leverage(pair, too_high)
            cx.log_check("leverage after the refusal", actual=connector.get_leverage(pair), expected=leverage)
            assert connector.get_leverage(pair) == leverage
        finally:
            await connector._execute_set_leverage(pair, leverage)
        cx.log_check("leverage restored", actual=connector.get_leverage(pair), expected=leverage)
        assert connector.get_leverage(pair) == leverage
        cx.log_pass("TEST_12")

    # ── 13. Position mode ──────────────────────────────────────────────────────

    @pytest.mark.free
    async def test_13_position_mode_oneway_only(self, cx: ConnectorWrapper):
        cx.log_section("TEST_13: position_mode")
        connector, pair = cx.connector, cx.cfg.trading_pair
        supported = connector.supported_position_modes()
        cx.log_value("supported_position_modes", [mode.name for mode in supported])
        if PositionMode.ONEWAY not in supported:
            pytest.skip(f"[{cx.cfg.connector_name}] supports no one-way mode; the tests assume one-way")

        succeeded, failed = _EventCollector(), _EventCollector()
        connector.add_listener(AccountEvent.PositionModeChangeSucceeded, succeeded)
        connector.add_listener(AccountEvent.PositionModeChangeFailed, failed)
        try:
            await connector._execute_set_position_mode(PositionMode.ONEWAY)
            cx.log_check("position_mode after setting ONEWAY", actual=connector.position_mode.name,
                         expected="ONEWAY")
            assert connector.position_mode == PositionMode.ONEWAY
            confirmed = [e for e in succeeded.events if e.trading_pair == pair and e.position_mode == PositionMode.ONEWAY]
            cx.log_check("ONEWAY success event", actual=len(confirmed), expected=">= 1")
            assert confirmed, "no PositionModeChangeSucceeded event for ONEWAY"

            if PositionMode.HEDGE in supported:
                cx.log("HEDGE is supported; not switched, because that would change the account's mode")
            else:
                connector.set_position_mode(PositionMode.HEDGE)  # the public call refuses it
                await asyncio.sleep(1)
                cx.log_check("position_mode after asking for HEDGE", actual=connector.position_mode.name,
                             expected="ONEWAY")
                assert connector.position_mode == PositionMode.ONEWAY
                assert not [e for e in succeeded.events if e.position_mode == PositionMode.HEDGE]
                ok, reason = await connector._trading_pair_position_mode_set(PositionMode.HEDGE, pair)
                cx.log_check("HEDGE refused", actual=ok, expected=False, note=reason)
                assert not ok
        finally:
            connector.remove_listener(AccountEvent.PositionModeChangeSucceeded, succeeded)
            connector.remove_listener(AccountEvent.PositionModeChangeFailed, failed)
        cx.log_pass("TEST_13")

    # ── 14. A resting buy locks margin ─────────────────────────────────────────

    @pytest.mark.free
    async def test_14_resting_buy_locks_margin(self, cx: ConnectorWrapper):
        cx.log_section("TEST_14: resting_buy_margin")
        await _require_flat(cx)
        await _resting_order_locks_margin(cx, TradeType.BUY)
        cx.log_pass("TEST_14")

    # ── 15. A short needs no coins ─────────────────────────────────────────────

    @pytest.mark.free
    async def test_15_resting_short_without_coins(self, cx: ConnectorWrapper):
        cx.log_section("TEST_15: resting_short")
        await _require_flat(cx)
        base = cx.cfg.trading_pair.split("-")[0]
        cx.log_value(f"{base}_held", cx.connector.get_available_balance(base),
                     note="a perpetual short needs margin only, not the coin")
        await _resting_order_locks_margin(cx, TradeType.SELL)
        cx.log_pass("TEST_15")

    # ── 16. Close-only orders with no position ─────────────────────────────────

    @pytest.mark.free
    async def test_16_close_only_with_no_position(self, cx: ConnectorWrapper):
        cx.log_section("TEST_16: close_only_no_position")
        await _require_flat(cx)
        mid = get_mid_price(cx)
        amount = cx.cfg.limit_buy_amount
        limit_price = round(mid * Decimal(str(cx.cfg.sell_price_offset)), 8)
        limit_id: Optional[str] = None
        market_id: Optional[str] = None
        try:
            # a) Close-only limit, priced far above the market so nothing can fill.
            limit_id = place_order(cx, TradeType.SELL, amount, limit_price, PositionAction.CLOSE)
            order = await wait_for_order_open(cx, limit_id)
            if order is None:
                outcome = f"refused ({_why_not_filled(cx, limit_id)})"
            else:
                outcome = "accepted and left resting: it can only reduce a position, and there is none"
                cancel_order(cx, limit_id)
                await wait_until_not_active(cx, limit_id)
            cx.log_value("close_only_LIMIT_outcome", outcome)

            # b) Close-only market order (CoinDCX refuses these outright).
            market_id = place_order(cx, TradeType.SELL, amount, mid, PositionAction.CLOSE, OrderType.MARKET)
            await wait_until_not_active(cx, market_id, timeout=cx.order_wait)
            await _capture_fills(cx, market_id, attempts=1)
            market_fills = _fills_for(cx, market_id)
            cx.log_value("close_only_MARKET_outcome", _why_not_filled(cx, market_id))
            cx.log_check("close_only_MARKET filled", actual=_filled(market_fills), expected=0)
            assert not market_fills, "a close-only market order filled with no position to close"

            await asyncio.sleep(_MARGIN_SETTLE_DELAY)
            await refresh_settled_positions(cx)
            cx.log_check("position after both orders", actual=position_on_pair(cx), expected=None)
            assert position_on_pair(cx) is None, "a close-only order opened a position"
        finally:
            await ensure_order_cancelled(cx, limit_id)
            await ensure_order_cancelled(cx, market_id)
            await flatten_position(cx, "test 16 cleanup")
        cx.log_pass("TEST_16")

    # ── 17. Start-up state ─────────────────────────────────────────────────────

    @pytest.mark.free
    async def test_17_positions_and_balance_match_rest(self, cx: ConnectorWrapper):
        cx.log_section("TEST_17: positions_and_balance")
        connector, pair = cx.connector, cx.cfg.trading_pair
        quote = pair.split("-")[1]

        cached = _positions_snapshot(connector)
        await refresh_positions(cx)
        rest = _positions_snapshot(connector)
        cx.log_check("positions cache vs REST", actual=f"cache={cached}", expected=f"REST={rest}")
        assert cached == rest, "the positions cache disagrees with REST (a phantom or missing position)"
        cx.log_check(f"no position on {pair}", actual=position_on_pair(cx), expected=None)
        assert position_on_pair(cx) is None

        buy_token, sell_token = collateral_token(cx, TradeType.BUY), collateral_token(cx, TradeType.SELL)
        base = pair.split("-")[0]
        fee = connector.get_fee(base, quote, OrderType.LIMIT, TradeType.BUY, position_action=PositionAction.OPEN,
                                amount=cx.cfg.limit_buy_amount, price=get_mid_price(cx), is_maker=False)
        cx.log_value("collateral_tokens", f"buy {buy_token}, sell {sell_token} (quote {quote})")
        cx.log_value("fee_estimate", f"{fee.percent} in {fee.percent_token or 'unspecified'}")
        if cx.cfg.margin_currency:
            cx.log_value("margin_wallet", f"{cx.cfg.margin_currency}, 1 {quote} = {cx.cfg.margin_rate}")
        assert buy_token == sell_token, "longs and shorts post different collateral"

        before = connector.get_available_balance(buy_token)
        await refresh_balances(cx)
        after = connector.get_available_balance(buy_token)
        diff = _pct_diff(before, after)
        cx.log_check(f"{buy_token} balance cache vs REST", actual=f"cache={before} REST={after}",
                     expected="diff <= 1%", note=f"diff={diff:.4f}%")
        assert after > 0, f"no {buy_token} margin available"
        assert diff <= 1, "the balance cache disagrees with REST"
        cx.log_pass("TEST_17")

    # ── 18. Long: open and close ───────────────────────────────────────────────

    @pytest.mark.paid(round_trips=1)
    async def test_18_long_open_and_close(self, cx: ConnectorWrapper):
        cx.log_section("TEST_18: long_round_trip")
        await _open_and_close(cx, TradeType.BUY, "TEST_18")

    # ── 19. Short: open and close ──────────────────────────────────────────────

    @pytest.mark.paid(round_trips=1)
    async def test_19_short_open_and_close(self, cx: ConnectorWrapper):
        cx.log_section("TEST_19: short_round_trip")
        await _open_and_close(cx, TradeType.SELL, "TEST_19")

    # ── 20. Fills vs REST ──────────────────────────────────────────────────────

    @pytest.mark.paid
    async def test_20_fills_match_rest(self, cx: ConnectorWrapper):
        cx.log_section("TEST_20: fills_vs_rest")
        if not cx.filled_orders:
            pytest.skip(f"[{cx.cfg.connector_name}] tests 18 and 19 filled no order this run, "
                        "so there are no fills to check")
        token = collateral_token(cx, TradeType.BUY)
        for order, action in cx.filled_orders:
            fills = _fills_for(cx, order.client_order_id)
            cx.log_value(f"{order.client_order_id} ({action.name})", f"{len(fills)} fill(s)")
            assert fills, f"no fill events for {order.client_order_id}"
            for fill in fills:
                cx.log_check("fill position action", actual=fill.position, expected=action.value)
                assert fill.position == action.value, "fill not marked with the order's open/close action"
                tokens = _fee_tokens(fill)
                cx.log_check("fee token", actual=tokens, expected={token},
                             note=f"fee {_fee_in(fill, token)} {token}")
                assert tokens == {token}, (
                    f"the fill's fee is in {tokens or 'nothing (no fee recorded)'}, expected {token}: a taker "
                    f"fill always pays a fee, and the PnL of tests 18-19 counts it in {token}")
                assert fill.trading_pair == cx.cfg.trading_pair and fill.amount > 0 and fill.price > 0
            await verify_personal_trades_cache(cx, order)
        cx.log_pass("TEST_20")

    # ── 21. Partial close ──────────────────────────────────────────────────────

    @pytest.mark.paid(round_trips=2)
    async def test_21_partial_close(self, cx: ConnectorWrapper):
        cx.log_section("TEST_21: partial_close")
        name = cx.cfg.connector_name
        part = cx.cfg.limit_sell_amount
        total = part * 2
        await _require_flat(cx)
        price = crossing_price(cx, TradeType.BUY)
        await assert_sufficient_balance(cx, TradeType.BUY, total, price)

        order_ids: List[str] = [place_order(cx, TradeType.BUY, total, price, PositionAction.OPEN)]
        try:
            opened = _filled(await _wait_for_fill(cx, order_ids[0], total))
            cx.log_check("open_filled", actual=opened, expected=total)
            assert opened >= total, f"[{name}] the opening buy did not fill: {_why_not_filled(cx, order_ids[0])}"
            position = await refresh_positions_until(cx, opened)
            cx.log_check("position after open", actual=position and position.amount, expected=opened)
            assert position is not None and position.amount == opened

            await asyncio.sleep(_MARGIN_SETTLE_DELAY)
            order_ids.append(place_order(cx, TradeType.SELL, part, crossing_price(cx, TradeType.SELL),
                                         PositionAction.CLOSE))
            closed = _filled(await _wait_for_fill(cx, order_ids[1], part))
            assert closed >= part, f"[{name}] the partial close did not fill: {_why_not_filled(cx, order_ids[1])}"
            # Logged, not asserted: does the user stream carry what is LEFT of the position?
            streamed, waited = await _wait_for_streamed_position(cx, PositionSide.LONG, opened - closed, exact=True)
            cached = position_on_pair(cx)
            cx.log_check("reduced position via user stream", actual=cached and cached.amount,
                         expected=opened - closed, note=f"{'arrived' if streamed else 'NOT seen'} after {waited:.1f}s")
            position = await refresh_positions_until(cx, opened - closed)
            cx.log_check("position after closing part", actual=position and position.amount,
                         expected=opened - closed)
            assert position is not None and position.position_side == PositionSide.LONG
            assert position.amount == opened - closed, "the partial close left the wrong size"

            await asyncio.sleep(_MARGIN_SETTLE_DELAY)
            rest_of_it = position.amount
            order_ids.append(place_order(cx, TradeType.SELL, rest_of_it, crossing_price(cx, TradeType.SELL),
                                         PositionAction.CLOSE))
            closed = _filled(await _wait_for_fill(cx, order_ids[2], rest_of_it))
            assert closed >= rest_of_it, f"[{name}] the final close did not fill: {_why_not_filled(cx, order_ids[2])}"
            await refresh_positions_until(cx, Decimal("0"))
            cx.log_check("position after closing the rest", actual=position_on_pair(cx), expected=None)
            assert position_on_pair(cx) is None
            cx.log_pass("TEST_21")
        finally:
            for client_id in order_ids:
                await ensure_order_cancelled(cx, client_id)
            await flatten_position(cx, "test 21 cleanup")
