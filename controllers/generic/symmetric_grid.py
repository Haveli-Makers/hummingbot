from decimal import Decimal
from typing import List, Optional

from pydantic import Field, ValidationError, field_validator

from hummingbot.core.data_type.common import MarketDict, OrderType, PositionMode, PriceType
from hummingbot.strategy_v2.controllers.controller_base import ControllerBase, ControllerConfigBase
from hummingbot.strategy_v2.executors.data_types import ConnectorPair
from hummingbot.strategy_v2.executors.symmetric_grid_executor.data_types import SymmetricGridExecutorConfig
from hummingbot.strategy_v2.models.base import RunnableStatus
from hummingbot.strategy_v2.models.executor_actions import CreateExecutorAction, ExecutorAction, StopExecutorAction
from hummingbot.strategy_v2.models.executors import CloseType
from hummingbot.strategy_v2.models.executors_info import ExecutorInfo


class SymmetricGridConfig(ControllerConfigBase):
    """
    Configuration for the Symmetric Grid controller.

    Places symmetric buy and sell orders at specified percentage distances from the fair price.
    Once a level fills it alternates sides: after its buy fills it re-places only its sell, and
    after its sell fills only its buy.

    On perpetual connectors the grid needs one-way position mode. position_mode only accepts
    ONEWAY; the strategy (v2_with_controllers) sets it and leverage on the connector at start, and
    the executor stops as FAILED if the connector still isn't in one-way mode a minute later.

    Fields marked is_updatable can be edited while the grid runs:
      - stop_loss, time_limit and price_refresh_tolerance apply to the running executor, which keeps
        its orders and PnL.
      - spreads, amounts_quote and reference_price replace it: its orders are cancelled and a new
        executor starts. The new one starts from zero, so it doesn't know the old one's PnL, or which
        levels were waiting to sell what they had bought.

    Example with USDT-INR on CoinDCX:
        fair_price = mid_price (or set reference_price)
        spreads = [0.01, 0.02, 0.03, 0.05]  (1%, 2%, 3%, 5%)
        amounts_quote = [200, 800, 200, 800]

        If mid_price = 85.0:
          Sell orders at: 85.85, 86.70, 87.55, 89.25
          Buy orders at: 84.15, 83.30, 82.45, 80.75
    """
    controller_type: str = "generic"
    controller_name: str = "symmetric_grid"

    leverage: int = 1
    position_mode: PositionMode = Field(default=PositionMode.ONEWAY)

    connector_name: str = Field(
        default="coindcx",
        json_schema_extra={"prompt_on_new": True, "prompt": "Enter the connector name (e.g., coindcx):"}
    )
    trading_pair: str = Field(
        default="USDT-INR",
        json_schema_extra={"prompt_on_new": True, "prompt": "Enter the trading pair (e.g., USDT-INR):"}
    )

    reference_price: Optional[Decimal] = Field(
        default=None,
        json_schema_extra={"prompt_on_new": True, "is_updatable": True,
                           "prompt": "Enter a fixed reference price, or leave blank for mid price:"}
    )

    spreads: List[Decimal] = Field(
        default=[Decimal("0.01"), Decimal("0.02"), Decimal("0.03"), Decimal("0.05")],
        json_schema_extra={"prompt_on_new": True, "is_updatable": True,
                           "prompt": "Enter comma-separated spread percentages (e.g., 0.01,0.02,0.03,0.05):"}
    )

    amounts_quote: List[Decimal] = Field(
        default=[Decimal("200"), Decimal("800"), Decimal("200"), Decimal("800")],
        json_schema_extra={"prompt_on_new": True, "is_updatable": True,
                           "prompt": "Enter comma-separated amounts in quote per level (e.g., 200,800,200,800):"}
    )

    open_order_type: OrderType = Field(default=OrderType.LIMIT_MAKER)

    # Risk management
    stop_loss: Optional[Decimal] = Field(default=None, json_schema_extra={"is_updatable": True})
    time_limit: Optional[int] = Field(default=None, json_schema_extra={"is_updatable": True})
    price_refresh_tolerance: Decimal = Field(
        default=Decimal("0.0005"),
        json_schema_extra={"is_updatable": True,
                           "prompt": "Price refresh tolerance as a fraction (e.g. 0.0005 = 0.05%):"}
    )

    # Sizing and pacing, passed straight to the executor
    min_order_amount_quote: Decimal = Field(default=Decimal("0"))
    order_frequency: int = Field(default=0)
    max_orders_per_batch: Optional[int] = Field(default=None)
    safe_extra_spread: Decimal = Field(default=Decimal("0.0001"))

    @field_validator('reference_price')
    @classmethod
    def validate_reference_price(cls, v):
        if v is not None and v <= 0:
            raise ValueError("reference_price must be positive (leave it blank to follow the mid price)")
        return v

    @field_validator('position_mode')
    @classmethod
    def validate_position_mode(cls, v):
        if v != PositionMode.ONEWAY:
            raise ValueError("position_mode must be ONEWAY: in HEDGE mode the grid's buys and sells never net off")
        return v

    @field_validator('spreads', mode='before')
    @classmethod
    def parse_spreads(cls, v):
        if isinstance(v, str):
            return [Decimal(x.strip()) for x in v.split(',')]
        return [Decimal(str(x)) for x in v]

    @field_validator('amounts_quote', mode='before')
    @classmethod
    def parse_amounts(cls, v):
        if isinstance(v, str):
            return [Decimal(x.strip()) for x in v.split(',')]
        return [Decimal(str(x)) for x in v]

    @field_validator('open_order_type', mode="before")
    @classmethod
    def validate_order_type(cls, v) -> OrderType:
        if isinstance(v, OrderType):
            return v
        if isinstance(v, int):
            return OrderType(v)
        if isinstance(v, str):
            if v.upper() in OrderType.__members__:
                return OrderType[v.upper()]
        raise ValueError(f"Invalid order type: {v}")

    def update_markets(self, markets: MarketDict) -> MarketDict:
        return markets.add_or_update(self.connector_name, self.trading_pair)


class SymmetricGrid(ControllerBase):
    """
    Symmetric Grid controller that uses SymmetricGridExecutor to place symmetric buy and sell
    orders around a fair price.

    It keeps one executor running, except after a protective exit (stop loss, time limit, not
    enough balance, failure): then it stays stopped until it is restarted.
    """
    HALT_CLOSE_TYPES = {CloseType.STOP_LOSS, CloseType.TIME_LIMIT, CloseType.INSUFFICIENT_BALANCE, CloseType.FAILED}
    # Executor config fields that follow the controller config while the grid runs (see SymmetricGridConfig)
    REBUILD_FIELDS = ("spread_percentages", "order_amounts_quote", "fair_price")
    IN_PLACE_FIELDS = ("stop_loss", "time_limit", "price_refresh_tolerance")

    def __init__(self, config: SymmetricGridConfig, *args, **kwargs):
        super().__init__(config, *args, **kwargs)
        self.config = config
        self._resumed_at: float = 0
        self._halt_logged_for: Optional[str] = None
        self._config_error_logged: Optional[str] = None
        self.initialize_rate_sources()

    def start(self):
        # Executors that stopped before this (re)start don't hold the controller back, so
        # restarting it (manual_kill_switch true, then false) resumes trading after a protective stop.
        self._resumed_at = self.market_data_provider.time()
        super().start()

    def initialize_rate_sources(self):
        self.market_data_provider.initialize_rate_sources([
            ConnectorPair(connector_name=self.config.connector_name,
                          trading_pair=self.config.trading_pair)
        ])

    def active_executors(self) -> List[ExecutorInfo]:
        return [e for e in self.executors_info if e.is_active]

    def protective_stop(self) -> Optional[ExecutorInfo]:
        """The latest executor that ended on a protective exit since the controller (re)started."""
        stopped = [e for e in self.executors_info
                   if e.close_type in self.HALT_CLOSE_TYPES and (e.close_timestamp or 0) >= self._resumed_at]
        return max(stopped, key=lambda e: e.close_timestamp or 0, default=None)

    def build_executor_config(self) -> Optional[SymmetricGridExecutorConfig]:
        """The executor config for the current controller config, or None (logged once) if it isn't valid."""
        try:
            executor_config = SymmetricGridExecutorConfig(
                timestamp=self.market_data_provider.time(),
                connector_name=self.config.connector_name,
                trading_pair=self.config.trading_pair,
                spread_percentages=list(self.config.spreads),
                order_amounts_quote=list(self.config.amounts_quote),
                fair_price=self.config.reference_price,
                order_type=self.config.open_order_type,
                stop_loss=self.config.stop_loss,
                time_limit=self.config.time_limit,
                leverage=self.config.leverage,
                price_refresh_tolerance=self.config.price_refresh_tolerance,
                min_order_amount_quote=self.config.min_order_amount_quote,
                order_frequency=self.config.order_frequency,
                max_orders_per_batch=self.config.max_orders_per_batch,
                safe_extra_spread=self.config.safe_extra_spread,
            )
        except ValidationError as e:
            error = "; ".join(detail["msg"] for detail in e.errors())
            if error != self._config_error_logged:
                self.logger().error(f"Controller {self.config.id}: the config can't be used until it is fixed: {error}")
                self._config_error_logged = error
            return None
        self._config_error_logged = None
        return executor_config

    def apply_config_changes(self, executor: ExecutorInfo) -> List[ExecutorAction]:
        """Bring a running executor in line with the controller config. See SymmetricGridConfig."""
        wanted = self.build_executor_config()
        if wanted is None:
            return []  # e.g. saved with spreads and amounts of different lengths: keep the grid that runs
        running = executor.config
        changed = [field for field in self.REBUILD_FIELDS if getattr(running, field) != getattr(wanted, field)]
        if changed:
            self.logger().info(f"Config changed ({', '.join(changed)}): replacing executor {executor.id}.")
            return [StopExecutorAction(controller_id=self.config.id, executor_id=executor.id)]
        for field in self.IN_PLACE_FIELDS:
            old, new = getattr(running, field), getattr(wanted, field)
            if old != new:
                # ExecutorInfo holds the executor's own config object, so the executor sees this on its next tick.
                setattr(running, field, new)
                self.logger().info(f"Config changed: {field} {old} -> {new} on running executor {executor.id}.")
        return []

    def determine_executor_actions(self) -> List[ExecutorAction]:
        active = self.active_executors()
        if len(active) > 0:
            # One that is already shutting down keeps its close type: a stop-loss must not turn into an early stop.
            return [action for executor in active if executor.status == RunnableStatus.RUNNING
                    for action in self.apply_config_changes(executor)]

        stopped = self.protective_stop()
        if stopped is not None:
            if stopped.id != self._halt_logged_for:
                self.logger().warning(
                    f"Executor {stopped.id} stopped with {stopped.close_type.name}; not starting a new one. "
                    f"Restart the controller (manual_kill_switch true, then false) to trade again."
                )
                self._halt_logged_for = stopped.id
            return []

        executor_config = self.build_executor_config()
        if executor_config is None:
            return []
        return [CreateExecutorAction(controller_id=self.config.id, executor_config=executor_config)]

    async def update_processed_data(self):
        pass

    def to_format_status(self) -> List[str]:
        status = []
        mid_price = self.market_data_provider.get_price_by_type(
            self.config.connector_name, self.config.trading_pair, PriceType.MidPrice)
        fair_price = self.config.reference_price if self.config.reference_price is not None else mid_price

        box_width = 114
        status.append("+" + "-" * box_width + "+")
        header = f"| Symmetric Grid - {self.config.connector_name} {self.config.trading_pair}"
        header += " " * (box_width - len(header) + 1) + "|"
        status.append(header)

        info_line = (f"| Mid Price: {mid_price:.4f} | Fair Price: {fair_price:.4f} | "
                     f"Levels: {len(self.config.spreads)} | "
                     f"Budget: {sum(self.config.amounts_quote):.2f}")
        info_line += " " * (box_width - len(info_line) + 1) + "|"
        status.append(info_line)

        for i, (spread, amount) in enumerate(zip(self.config.spreads, self.config.amounts_quote)):
            buy_price = fair_price * (1 - spread)
            sell_price = fair_price * (1 + spread)
            level_line = (f"|  L{i}: spread={float(spread) * 100:.2f}% | "
                          f"Buy: {buy_price:.4f} | Sell: {sell_price:.4f} | Amount: {amount:.2f}")
            level_line += " " * (box_width - len(level_line) + 1) + "|"
            status.append(level_line)

        status.append("+" + "-" * box_width + "+")

        for executor in self.active_executors():
            ci = executor.custom_info
            perf_line = (f"| PnL: R={ci.get('realized_pnl_quote', 0):.4f} U={ci.get('unrealized_pnl_quote', 0):.4f} | "
                         f"Fees: {ci.get('total_fees_quote', 0):.4f} | "
                         f"Inventory: {ci.get('net_inventory_base', 0):.6f} | "
                         f"Fills: {len(ci.get('filled_orders', []))}")
            perf_line += " " * (box_width - len(perf_line) + 1) + "|"
            status.append(perf_line)

            for level_info in ci.get("levels", []):
                lev_line = (f"|  {level_info['id']}: spread={level_info['spread_pct'] * 100:.2f}% | "
                            f"Buy@{level_info['buy_price']:.4f} [{level_info['buy_state']}] | "
                            f"Sell@{level_info['sell_price']:.4f} [{level_info['sell_state']}] | "
                            f"Next: {level_info.get('pending_side', '?')}")
                lev_line += " " * (box_width - len(lev_line) + 1) + "|"
                status.append(lev_line)

        stopped = self.protective_stop() if len(self.active_executors()) == 0 else None
        if len(self.active_executors()) == 0 and (self.config.manual_kill_switch
                                                  or self.status == RunnableStatus.TERMINATED):
            no_exec = ("| Controller stopped (manual kill switch) - no new executor will be created. "
                       "Set manual_kill_switch: false to restart")
            no_exec += " " * (box_width - len(no_exec) + 1) + "|"
            status.append(no_exec)
        elif stopped is not None:
            no_exec = (f"| Stopped: last executor ended with {stopped.close_type.name}. "
                       f"Restart the controller to trade again")
            no_exec += " " * (box_width - len(no_exec) + 1) + "|"
            status.append(no_exec)
        elif len(self.active_executors()) == 0:
            no_exec = "| No active executor - will create on next tick"
            no_exec += " " * (box_width - len(no_exec) + 1) + "|"
            status.append(no_exec)

        status.append("+" + "-" * box_width + "+")
        return status
