from decimal import Decimal
from enum import Enum
from typing import List, Literal, Optional

from pydantic import BaseModel, ConfigDict, model_validator

from hummingbot.core.data_type.common import OrderType
from hummingbot.strategy_v2.executors.data_types import ExecutorConfigBase
from hummingbot.strategy_v2.models.executors import TrackedOrder


class FairPriceType(Enum):
    """Price type used to determine the fair price for the symmetric grid."""
    MidPrice = "MidPrice"


class SymmetricGridExecutorConfig(ExecutorConfigBase):
    """
    Configuration for the Symmetric Grid Executor.

    Places symmetric buy and sell orders at specified percentage distances from a fair price.
    Once a level fills it alternates sides: after its buy fills it re-places only its sell, and
    after its sell fills only its buy.

    min_order_amount_quote is an extra floor on top of the exchange's own minimum notional; the
    default of 0 leaves only the exchange's minimum.
    """
    type: Literal["symmetric_grid_executor"] = "symmetric_grid_executor"
    connector_name: str
    trading_pair: str

    spread_percentages: List[Decimal]
    order_amounts_quote: List[Decimal]
    fair_price: Optional[Decimal] = None
    fair_price_type: FairPriceType = FairPriceType.MidPrice

    order_type: OrderType = OrderType.LIMIT
    order_frequency: int = 0
    max_orders_per_batch: Optional[int] = None
    safe_extra_spread: Decimal = Decimal("0.0001")
    min_order_amount_quote: Decimal = Decimal("0")
    price_refresh_tolerance: Decimal = Decimal("0.0005")

    stop_loss: Optional[Decimal] = None
    time_limit: Optional[int] = None
    leverage: int = 20

    model_config = ConfigDict(arbitrary_types_allowed=True)

    @model_validator(mode="after")
    def validate_levels(self):
        if len(self.spread_percentages) != len(self.order_amounts_quote):
            raise ValueError("spread_percentages and order_amounts_quote must have the same length")
        if any(s <= 0 for s in self.spread_percentages):
            raise ValueError("All spread_percentages must be positive")
        if any(s >= 1 for s in self.spread_percentages):
            raise ValueError("All spread_percentages must be less than 1.0 (100%)")
        if any(a <= 0 for a in self.order_amounts_quote):
            raise ValueError("All order_amounts_quote must be positive")
        if not self.spread_percentages:
            raise ValueError("spread_percentages must not be empty")
        if self.fair_price is not None and self.fair_price <= 0:
            raise ValueError("fair_price must be positive (leave it unset to follow the mid price)")
        return self


class SymmetricGridOrderState(Enum):
    """State of an individual order (buy or sell) within a grid level."""
    NOT_ACTIVE = "NOT_ACTIVE"
    ORDER_PLACED = "ORDER_PLACED"
    ORDER_FILLED = "ORDER_FILLED"


class SymmetricGridLevel(BaseModel):
    """
    Represents a single grid level with independent buy and sell orders.

    Each level is defined by a spread percentage from the fair price and an order amount.
    Once a level fills it alternates sides: after its buy fills it waits for its sell to fill
    before buying again (and vice versa), which caps the inventory it builds up at about one order.

    pending_side tracks which side to place next:
      - "both" → place both buy and sell (initial state, if sufficient balance on both sides)
      - "buy"  → place a buy order (after a sell fills)
      - "sell" → place a sell order (after a buy fills)

    carry_base is what the level has traded outside that alternation and not yet made up for: base
    bought (+) or sold (-) by orders that were cancelled part-way, or that filled after their cancel
    was confirmed. The next buy is that much smaller and the next sell that much bigger. buy_carry
    and sell_carry are the part of it the live orders account for once they fill.
    """
    id: str
    spread_pct: Decimal
    amount_quote: Decimal
    buy_order: Optional[TrackedOrder] = None
    sell_order: Optional[TrackedOrder] = None
    pending_side: Literal["buy", "sell", "both"] = "both"
    carry_base: Decimal = Decimal("0")
    buy_carry: Decimal = Decimal("0")
    sell_carry: Decimal = Decimal("0")
    model_config = ConfigDict(arbitrary_types_allowed=True)

    @property
    def buy_state(self) -> SymmetricGridOrderState:
        if self.buy_order is None:
            return SymmetricGridOrderState.NOT_ACTIVE
        elif self.buy_order.is_filled:
            return SymmetricGridOrderState.ORDER_FILLED
        else:
            return SymmetricGridOrderState.ORDER_PLACED

    @property
    def sell_state(self) -> SymmetricGridOrderState:
        if self.sell_order is None:
            return SymmetricGridOrderState.NOT_ACTIVE
        elif self.sell_order.is_filled:
            return SymmetricGridOrderState.ORDER_FILLED
        else:
            return SymmetricGridOrderState.ORDER_PLACED

    def get_buy_price(self, fair_price: Decimal) -> Decimal:
        """Calculate buy order price: fair_price * (1 - spread_pct)"""
        return fair_price * (1 - self.spread_pct)

    def get_sell_price(self, fair_price: Decimal) -> Decimal:
        """Calculate sell order price: fair_price * (1 + spread_pct)"""
        return fair_price * (1 + self.spread_pct)

    def reset_buy_order(self):
        self.buy_order = None
        self.buy_carry = Decimal("0")

    def reset_sell_order(self):
        self.sell_order = None
        self.sell_carry = Decimal("0")

    def reset_level(self):
        self.reset_buy_order()
        self.reset_sell_order()
        self.pending_side = "both"
        self.carry_base = Decimal("0")
