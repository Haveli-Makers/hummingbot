"""
Order sizing for the e2e suite: the smallest orders an exchange accepts, and the
trading pair whose fill round trip costs the least.

Only tests 07 and 10 spend money: each buys at the ask and sells the same amount
back at the bid. What a round trip costs is roughly

    order value × (spread + buy fee + sell fee + tax on the sell)

so the cheapest run uses the smallest order the exchange accepts, on the pair with
the tightest spread. The resting orders of tests 02-07 never fill, so their price
offsets cost nothing.

On a perpetual exchange the paid tests (18, 19, 21 of test_perpetual_e2e.py) open
a position at the market and close it again: the same sum with taker fees on both
legs and no tax. What the account needs there is margin, order value ÷ leverage,
not the whole order value (see margin_needed).

Pure functions only: no connector, no network and no .env, so they can be unit
tested offline. test_connector_e2e.py feeds them the connector's trading rules,
order books, fee rates and balances.
"""

from dataclasses import dataclass
from decimal import ROUND_CEILING, Decimal
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

ZERO = Decimal("0")

# Minimum order values the exchanges enforce but leave out of their trading rules,
# by connector name, then quote currency. Both measured live on 2026-09-23.
UNPUBLISHED_MIN_ORDER_VALUE: Dict[str, Dict[str, Decimal]] = {
    # HTTP 406, code 2031: "Minimum buy amount must be worth 50 INR."
    "wazirx": {"INR": Decimal("50")},
    # HTTP 400: "Please place order from 60 to 10000000"
    "csx": {"INR": Decimal("60")},
}

# Tax withheld from every sell, by quote currency: India's 1% TDS on crypto sales.
SELL_TAX_BY_QUOTE: Dict[str, Decimal] = {"INR": Decimal("0.01")}

# Head-room above the minimum order value, so an order sized when the connector
# starts still clears it after the price moves during the run.
SIZE_MARGIN = Decimal("1.03")

# The fill tests buy at best ask + 1% and sell back at best bid - 1%.
TAKER_PREMIUM = Decimal("0.01")

# Test 05 holds three resting buys at once.
MAX_RESTING_BUYS = 3

# Perpetual tests: leverage set before any order when .env leaves {KEY}_LEVERAGE
# empty, and how many fill sizes the partial-close test (21) opens.
DEFAULT_LEVERAGE = 5
PARTIAL_CLOSE_MULTIPLE = 2

# Price offsets used when .env leaves them empty: 5% from mid, too far to fill in
# the seconds an order rests, and inside CoinDCX's ±20% price band.
AUTO_BUY_PRICE_OFFSET = 0.95
AUTO_SELL_PRICE_OFFSET = 1.05
# Test 06 moves the edited order UP by |buy offset - edit multiplier|: 0.95 → 0.96.
AUTO_EDIT_PRICE_MULTIPLIER = 0.94

Levels = Sequence[Tuple[Decimal, Decimal]]


def round_up_to_step(amount: Decimal, step: Decimal) -> Decimal:
    """`amount` rounded UP to a whole number of `step`s (unchanged when there is no step)."""
    if step <= 0:
        return amount
    return (amount / step).to_integral_value(rounding=ROUND_CEILING) * step


def min_order_value(
    connector_name: str,
    quote: str,
    published: Iterable[Optional[Decimal]],
    override: Optional[Decimal] = None,
) -> Tuple[Decimal, str]:
    """
    The smallest order value the exchange accepts for a pair, and where it came from.

    `published` are the trading rule's own minimums (min_notional_size and
    min_order_value). The floor from UNPUBLISHED_MIN_ORDER_VALUE, or the .env
    `override` in its place, is used when it is higher.
    """
    exchange_floor = max([v for v in published if v is not None and v > 0], default=ZERO)
    if override is not None:
        extra, extra_source = override, ".env MIN_ORDER_VALUE"
    else:
        extra = UNPUBLISHED_MIN_ORDER_VALUE.get(connector_name, {}).get(quote.upper(), ZERO)
        extra_source = "measured floor, not published by the exchange"
    if extra > exchange_floor:
        return extra, extra_source
    if exchange_floor > 0:
        return exchange_floor, "exchange trading rules"
    return ZERO, "none published"


def smallest_amount(
    min_value: Decimal,
    price: Decimal,
    step: Decimal,
    min_size: Decimal = ZERO,
    margin: Decimal = SIZE_MARGIN,
) -> Decimal:
    """
    The smallest amount on the size step whose value at `price` clears
    `min_value × margin`, and that is at least `min_size` and one step.
    """
    if price <= 0:
        raise ValueError(f"price must be positive, got {price}")
    amount = round_up_to_step(min_value * margin / price, step)
    return max(amount, round_up_to_step(min_size, step), step if step > 0 else ZERO)


def resting_buy_amount(
    min_value: Decimal,
    mid: Decimal,
    buy_offset: float,
    step: Decimal,
    min_size: Decimal = ZERO,
    margin: Decimal = SIZE_MARGIN,
) -> Decimal:
    """Amount for the resting buys of tests 02-06, sized at their lowest price, mid × buy offset."""
    return smallest_amount(min_value, mid * Decimal(str(buy_offset)), step, min_size, margin)


def fill_amount(
    min_value: Decimal,
    best_bid: Decimal,
    step: Decimal,
    min_size: Decimal = ZERO,
    buy_fee: Decimal = ZERO,
    margin: Decimal = SIZE_MARGIN,
) -> Decimal:
    """
    Amount the fill tests buy and sell back. Sized at the sell-back's price,
    best bid - 1%, with room for a buy fee taken out of the coin received, so
    the sell-back clears the minimum too and nothing is left stranded.
    """
    sell_back_price = best_bid * (1 - TAKER_PREMIUM)
    return smallest_amount(min_value / (1 - buy_fee), sell_back_price, step, min_size, margin)


def average_fill_price(levels: Levels, amount: Decimal) -> Optional[Decimal]:
    """Average price of taking `amount` from one side of a book (best level first); None if it is too thin."""
    if amount <= 0:
        return None
    remaining, cost = amount, ZERO
    for price, size in levels:
        take = min(remaining, size)
        cost += take * price
        remaining -= take
        if remaining <= 0:
            return cost / amount
    return None


def round_trip_cost(
    amount: Decimal,
    asks: Levels,
    bids: Levels,
    buy_fee: Decimal = ZERO,
    sell_fee: Decimal = ZERO,
    sell_tax: Decimal = ZERO,
) -> Optional[Decimal]:
    """Quote spent buying `amount` at the asks minus quote received selling it at the bids; None if the book is too thin."""
    buy_price = average_fill_price(asks, amount)
    sell_price = average_fill_price(bids, amount)
    if buy_price is None or sell_price is None:
        return None
    spent = amount * buy_price * (1 + buy_fee)
    received = amount * sell_price * (1 - sell_fee - sell_tax)
    return spent - received


def quote_needed(
    resting_amount: Decimal,
    resting_price: Decimal,
    fill_size: Decimal,
    best_ask: Decimal,
) -> Decimal:
    """Most quote the suite locks at once: three resting buys (test 05), or one fill buy at ask + 1%."""
    return max(
        MAX_RESTING_BUYS * resting_amount * resting_price,
        fill_size * best_ask * (1 + TAKER_PREMIUM),
    )


def margin_needed(
    resting_amount: Decimal,
    resting_price: Decimal,
    fill_size: Decimal,
    best_ask: Decimal,
    leverage: int,
) -> Decimal:
    """
    Most margin a perpetual run locks at once: three resting orders (test 05), or
    the partial-close test's position of two fill sizes at ask + 1% (test 21), each
    divided by the leverage.
    """
    if leverage < 1:
        raise ValueError(f"leverage must be at least 1, got {leverage}")
    largest_value = max(
        MAX_RESTING_BUYS * resting_amount * resting_price,
        PARTIAL_CLOSE_MULTIPLE * fill_size * best_ask * (1 + TAKER_PREMIUM),
    )
    return largest_value / leverage


@dataclass
class PairEstimate:
    trading_pair: str
    min_order_value: Decimal
    min_value_source: str
    resting_amount: Decimal
    fill_amount: Decimal
    best_bid: Decimal
    best_ask: Decimal
    round_trip_cost: Optional[Decimal]  # None: the book is too thin to price a fill
    quote_needed: Decimal
    quote_available: Decimal
    base_available: Decimal = ZERO

    @property
    def base(self) -> str:
        return self.trading_pair.split("-")[0]

    @property
    def quote(self) -> str:
        return self.trading_pair.split("-")[1]

    @property
    def affordable(self) -> bool:
        return self.quote_available >= self.quote_needed

    @property
    def holds_base(self) -> bool:
        """
        True when the account already holds a fill order's worth of the base coin.
        Test 07 then skips its own buy and sells the account's coins instead.
        """
        return self.base_available >= self.fill_amount

    @property
    def spread_pct(self) -> Decimal:
        return (self.best_ask - self.best_bid) / self.best_bid * 100


def choose_pair(estimates: List[PairEstimate]) -> PairEstimate:
    """
    The candidate with the cheapest fill round trip. Prefers, in order: pairs the
    account can fund and holds none of (so the tests only sell coins they bought),
    then any pair it can fund, then any pair. Costs are compared in quote currency,
    so every candidate must share the same quote.
    """
    quotes = {e.quote for e in estimates}
    if len(quotes) > 1:
        raise ValueError(
            f"candidates mix quote currencies {sorted(quotes)}; their costs can't be "
            "compared, so list pairs with one quote currency"
        )
    priced = [e for e in estimates if e.round_trip_cost is not None]
    if not priced:
        raise ValueError("no candidate's order book is deep enough to price a fill")
    pool = ([e for e in priced if e.affordable and not e.holds_base]
            or [e for e in priced if e.affordable]
            or priced)
    return min(pool, key=lambda e: e.round_trip_cost)


def parse_pair_list(raw: Optional[str]) -> List[str]:
    """'btc-inr, ETH-INR,,btc-inr' → ['BTC-INR', 'ETH-INR']: upper-cased, blanks and repeats dropped."""
    pairs: List[str] = []
    for item in (raw or "").split(","):
        pair = item.strip().upper()
        if pair and pair not in pairs:
            pairs.append(pair)
    return pairs
