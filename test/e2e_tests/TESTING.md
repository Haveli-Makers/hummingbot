# Hummingbot Connector E2E Tests

End-to-end tests that run **directly against live exchange connectors** using the
Hummingbot connector stack — no API-server, no dashboard, no intermediary.

Each test instantiates a real connector, calls into it the same way a strategy
would, and asserts on real exchange state (order book, in-flight orders, balances,
trade history).

> **Free and paid tests.** `pytest test/e2e_tests/ -v` runs only the **free** tests
> (01–06, 09): their orders never fill, so nothing is spent. The **paid** tests (07, 08,
> 10) buy and sell at the market and cost real money; they run only when you add
> `--paid`, which prints each exchange's estimated cost before its first paid order.
> See [Running the Tests](#running-the-tests).
>
> **Perpetual (futures) exchanges** (`coindcx_perpetual`, `wazirx_perpetual`,
> `delta_perpetual`) run the free tests 01–06 and 09 too, plus their own tests 11–21 in `test_perpetual_e2e.py`: funding, leverage,
> margin and positions. See [Perpetual Tests (11–21)](#perpetual-tests-1121).

---
## Table of Contents
- [Prerequisites](#prerequisites)
- [Configuration](#configuration)
- [Running the Tests](#running-the-tests)
- [The 10 Tests](#the-10-tests)
- [Perpetual Tests (11–21)](#perpetual-tests-1121)
- [Adding a New Exchange](#adding-a-new-exchange)
- [How It Works Internally](#how-it-works-internally)
- [Troubleshooting](#troubleshooting)
- [CI Integration](#ci-integration)

---

## Prerequisites

| Requirement | Notes |
|---|---|
| Hummingbot conda environment | `conda activate hummingbot` before running |
| Real exchange accounts | Tests place and immediately cancel real (tiny) orders |
| API keys with **spot trading** permission | Read + Trade; no withdraw permission needed |
| `python-dotenv` | Already in hummingbot deps; provides `dotenv_values()` |
| `pytest-asyncio >= 1.0` | `asyncio_mode = auto` used in `pytest.ini` |

---

## Configuration

### 1. Create your `.env` file

```bash
cp test/e2e_tests/.env.example test/e2e_tests/.env
```

The `.env` file is **never committed** (it contains real API keys). The test loader
uses `dotenv_values()` which reads **only** the `.env` file — OS/shell environment
variables are never consulted.

### 2. Enable an exchange

```ini
TEST_BINANCE=true
```

Set to `false` (or omit the line entirely) to skip that exchange.

### 3. Add credentials

Credentials use the format:

```
{KEY}_CRED_{exact_connector_param_name}=value
```

The `{exact_connector_param_name}` must match the parameter name in the connector's
`ConfigMap` class exactly (case-sensitive). Find them in:

```
hummingbot/connector/exchange/{connector_name}/{connector_name}_utils.py
```

**Example — Binance:**

```ini
BINANCE_CRED_binance_api_key=abc123
BINANCE_CRED_binance_api_secret=xyz789
```

**Example — KuCoin (three credential fields):**

```ini
KUCOIN_CRED_kucoin_api_key=abc123
KUCOIN_CRED_kucoin_secret_key=xyz789
KUCOIN_CRED_kucoin_passphrase=mypassphrase
```

### 4. Optional overrides per exchange

Order sizes and price offsets are worked out for you; set one only to force it
(see [Automatic order sizing](#automatic-order-sizing) below).

```ini
BINANCE_TRADING_PAIR=BTC-USDT          # default: ETH-USDT
BINANCE_PAIR_CANDIDATES=               # e.g. BTC-USDT,ETH-USDT: test the cheapest one
BINANCE_LIMIT_BUY_AMOUNT=              # empty = automatic; in the base asset
BINANCE_LIMIT_SELL_AMOUNT=             # empty = automatic; in the base asset
BINANCE_MIN_ORDER_VALUE=               # raises the minimum the sizing aims for (quote)
BINANCE_BUY_PRICE_OFFSET=              # empty = 0.95 (5% below mid)
BINANCE_SELL_PRICE_OFFSET=             # empty = 1.05 (5% above mid)
BINANCE_EDIT_PRICE_MULTIPLIER=         # empty = 0.94 (test 06 moves the buy up to 0.96)

# Per-exchange timing (override global defaults)
BINANCE_ORDER_PROPAGATION_WAIT=10      # seconds to wait for order in in_flight_orders
BINANCE_CANCEL_PROPAGATION_WAIT=15     # seconds to wait for cancelled order to leave

# Venue capability flags
COINSWITCH_NO_REST_TRADE_HISTORY=true  # see below — set ONLY when truly unsupported
ZEBPAY_NO_PAID_TESTS=true              # see below — no paid tests here, even with --paid
```

#### `{KEY}_NO_PAID_TESTS`

Keeps the paid tests (07, 08, 10) off one exchange even in a `--paid` run: they show as
skipped, and the suite doesn't even connect to that exchange for them. It is set for
ZebPay, where no order may fill for now (team lead, 14 Dec). The free tests still run there.

#### `{KEY}_NO_REST_TRADE_HISTORY`

Declares that the venue has **no per-order trades REST endpoint**, so fills can only
come from the user stream and there is nothing to reconcile them against. Set it for
CoinSwitch and CSX; leave it unset everywhere else. (CSX reads a fill from the order's
own status and returns only the part not yet recorded, so REST is empty once it is.)

It matters because `verify_personal_trades_cache` cross-checks in-memory fills against
REST trade history. When REST returns nothing:

* **flag set** → the cross-check is skipped (expected for that venue);
* **flag unset** → the test **fails**, because an empty REST result for an order that
  demonstrably filled means the REST fill path is broken.

Skipping unconditionally would hide a genuinely broken fill path on CoinDCX/WazirX
behind the same warning that is legitimate for CoinSwitch and CSX.

#### Automatic order sizing

Only tests 07 and 10 cost money (they run only with `--paid`; see
[Running the Tests](#running-the-tests)): each buys at the ask and sells the same amount back
at the bid, paying roughly *order value × (spread + fees + 1% TDS on INR sells)*. So the
suite makes those orders as small as the exchange allows. Once the connector is ready
it reads, from the connector's own trading rules, order book and fee rates:

* **Minimum order value** — the higher of the exchange's published minimum and the
  two minimums the exchanges enforce without publishing them: WazirX ₹50, CSX ₹60
  (`UNPUBLISHED_MIN_ORDER_VALUE` in `order_sizing.py`). `{KEY}_MIN_ORDER_VALUE` raises it,
  for when an exchange raises its minimum before the table is updated.
* **Size step** — amounts are rounded **up** to it, so they never fall under the minimum.

Then it sizes, each with 3% head-room for price moves during the run:

| Setting | Used by | Sized so that |
|---|---|---|
| `LIMIT_BUY_AMOUNT` | Resting buys of tests 02–06 (never fill) | the buy at `BUY_PRICE_OFFSET × mid` clears the minimum |
| `LIMIT_SELL_AMOUNT` | Tests 07 and 10: bought, then sold back | the sell-back at best bid − 1%, after a buy fee, still clears the minimum, so no coin is left stranded |

The log's `AUTO SIZING` section shows every input, the amounts chosen and the
estimated cost of tests 07 + 10. A value set in `.env` is used as given.

**Cheapest pair.** `{KEY}_PAIR_CANDIDATES=BTC-INR,ETH-INR,USDT-INR` subscribes to every
candidate, prices each one's fill round trip from its live order book (walking the
book when the top level is too small), and tests the cheapest one the account can
fund. It passes over a pair whose coin the account already holds (a fill order's
worth or more): test 07 would skip its own buy and sell your coins instead. Such a
pair is used only when every affordable candidate is held, with a warning in the log.
`TRADING_PAIR` is then ignored. Rules: candidates share one quote currency (costs
are compared in it), the amounts stay empty (they would be in one pair's coin), and a
pair the exchange doesn't list stops the run with its name.

### 5. The five INR exchanges

`.env.example` has a ready block for each. Use **test-account keys**: the suite places real orders.

| Exchange | Credentials | What else to know |
|---|---|---|
| WazirX | `wazirx_api_key`, `wazirx_api_secret` | API key rotation: up to five keys of one account, comma-separated and matched by position |
| CoinDCX | `coindcx_api_key`, `coindcx_api_secret` | Optional `coindcx_proxy_url` sends all CoinDCX traffic through a proxy (e.g. for an IP-whitelisted key); keep `COINDCX_READY_TIMEOUT=60` with it |
| CSX | `csx_api_key`, `csx_api_secret` (sub-account keys; master keys get 401) | `csx_proxy_url` is **required**: CSX answers 403 to any IP that isn't whitelisted. `CSX_NO_REST_TRADE_HISTORY=true` (see above). No account WebSocket: balances and orders are polled every 2–3 s |
| CoinSwitch | `coinswitch_api_key`, `coinswitch_api_secret` | `COINSWITCH_NO_REST_TRADE_HISTORY=true` (see above) |
| ZebPay | `zebpay_api_key`, `zebpay_api_secret` | `zebpay_proxy_url` is **required**: ZebPay only answers allowlisted IPs (empty falls back to the `ZEBPAY_PROXY_URL` environment variable). Orders must be ₹99 or more. No WebSocket at all: the order book, balances, open orders and fills are polled over REST, so its waits are longer, and test 10 checks that poll rather than a socket |

An empty `{KEY}_CRED_…=` line is not passed to the connector, so an optional setting can stay blank.

### 6. CoinDCX Perpetual (futures)

`.env.example` has a `COINDCX_PERPETUAL` block. Use a **test account's** futures keys, with
margin in its futures wallet (INR or USDT; set `coindcx_perpetual_margin_currency` to match).

| Setting | What it does |
|---|---|
| `COINDCX_PERPETUAL_PAIR_CANDIDATES=TRX-USDT,XRP-USDT,DOGE-USDT,SOL-USDT` | Every contract is quoted in USDT; these have the smallest minimum (6 USDT). The cheapest to open and close is tested |
| `COINDCX_PERPETUAL_LEVERAGE=5` | Set on the pair before any order. Margin locked = order value ÷ leverage: at 5x the smallest TRX order locks ≈ ₹125. Stay within the pair's published maximum (TRX 20x, SOL 5x). CoinDCX doesn't hold to it: its limit depends on the position size (it accepted 21x on TRX, and refused 1000x saying the limit is 30x) |
| `coindcx_perpetual_proxy_url` | Optional: REST and both Socket.IO streams go through it. Required when the key is bound to the proxy's IP: CoinDCX answers a direct connection with 401 "Invalid credentials", and without the proxy on the streams no order, position or balance update arrives (tests 18 and 19 fail) |

The connector converts an INR wallet to USDT at CoinDCX's own futures conversion rate (a fixed
106 INR per USDT in Dec 2026, not the spot price), so balances in the log are in USDT; the
paid cost line shows INR too.

### 7. WazirX Perpetual (futures)

`.env.example` has a `WAZIRX_PERPETUAL` block. It needs futures activated on the account, an API
key allowed to trade futures, and about ₹400 free in the **futures** wallet (not the spot one).

| Setting | What it does |
|---|---|
| `WAZIRX_PERPETUAL_PAIR_CANDIDATES=ZEC-INR,SOL-INR,XRP-INR,DOGE-INR` | INR pairs only: every WazirX contract takes its margin from the INR wallet, so nothing is converted. Their minimum order is ≈ ₹550 (BTC-INR's is ≈ ₹11,000). The cheapest to open and close is tested |
| `WAZIRX_PERPETUAL_LEVERAGE=5` | Sent with every opening order: WazirX has no set-leverage call. At 5x the smallest order locks ≈ ₹115, and test 05 holds three |
| `wazirx_perpetual_proxy_url` | Optional: REST and the WebSocket go through it. Required when the key is bound to the proxy's IP |

What differs from CoinDCX:

* **Refused by the connector, not by WazirX.** Test 12's 1000x and test 16's close-only orders
  never reach the exchange: the connector checks the contract's published maximum itself, and
  finds no position to close. Tests 14, 15, 18 and 19 show that WazirX really applies the leverage.
* **Fees include GST.** A fill's fee is 0.04% plus 18% GST (≈ ₹0.28 on a ₹590 order), so in tests
  18 and 19 the wallet matches the fills to within a paisa or two (the log's `off by`: WazirX
  rounds to paise). The check allows 0.05% of the position (≈ ₹0.3), less than the ≈ ₹0.56 of
  fees, so missing fees still fail it. The cost estimate uses 0.04% without GST, so an open and
  close costs ≈ ₹0.1 more than it says.
* **One new order at a time.** Of several orders arriving together WazirX accepts one and rejects
  the rest (HTTP 409, code 3504), so the connector sends each once the one before it is answered.
  Test 05, which places three at once, covers it.
* **One request per second per endpoint** (code 2136 above that), so checks that re-read orders,
  positions or balances take a little longer.

### 8. Delta Exchange India Perpetual (futures)

`.env.example` has a `DELTA_PERPETUAL` block. It needs an API key with the trading permission and a
few dollars in the USD wallet, with the account in **isolated** margin mode: tests 12, 14, 15 and 18
expect an order's margin to be its value ÷ leverage.

| Setting | What it does |
|---|---|
| `DELTA_PERPETUAL_PAIR_CANDIDATES=XRP-USD,DOGE-USD,SOL-USD` | Orders are whole contracts, so the smallest order is one contract, and its size differs from pair to pair. The cheapest to open and close is tested. Left out: BTC-USD, whose contract is the largest (test 05 holds three), and ETH-USD, whose price band is only ±5% of the mark price, exactly where the free tests' orders rest (±10% on these three) |
| `DELTA_PERPETUAL_LEVERAGE=5` | Set on the pair in the account before any order, and left there afterwards |
| `delta_perpetual_proxy_url` | Optional: REST and both WebSockets go through it. Needed when the key lists the proxy's IP rather than yours |

What differs from CoinDCX and WazirX:

* **The position list is late.** Delta's REST list of positions can take up to 10 s to show a change,
  so it can say "no position" while one is open. The paid tests re-read it for up to 12 s
  (`_POSITION_LAG`), and the safety net waits that long after the last order or fill before it
  believes that nothing is open. The log's `REST_position_size` says how long it took.
* **No leverage on positions.** Delta doesn't say which leverage a position has, so the connector
  reports the one set on the contract. Test 18 checks that; tests 14 and 15 show that Delta applies it.
* **No minimum order value.** The log warns that the exchange publishes none; one contract is the minimum.
* **Costs are tiny.** Fees are 0.05% plus 18% GST on each leg, about 0.12% for an open and close, plus
  the spread. The wallet has 8 decimals, so the wallet check of tests 18 and 19 allows 0.05% of the
  position with no fixed minimum. The cost estimate leaves GST out.
* **Funding time.** Delta's REST ticker has no next funding time, so the connector works it out from
  the contract's funding interval until the `funding_rate` stream sends it.

### Global timing defaults

```ini
ORDER_PROPAGATION_WAIT=10
CANCEL_PROPAGATION_WAIT=15
CONNECTOR_READY_TIMEOUT=60
```

---

## Running the Tests

From the **repository root**, with the hummingbot conda env activated. There are two
kinds of test, and each has its own command:

| Command | Runs | Cost |
|---|---|---|
| `pytest test/e2e_tests/ -v` | **Free tests**: 01–06 and 09; on perpetual exchanges also 11–17. Their orders rest far from the market and never fill. The paid tests show as `SKIPPED (costs real money …)` | Nothing |
| `pytest test/e2e_tests/ -v --paid` | **Paid tests only**: 07, 08 and 10 on spot exchanges, 18–21 on perpetual ones. They trade at the market | Real money: about 1–1.5 INR per buy-and-sell on the INR exchanges, two per exchange; about 0.8 INR per open-and-close on CoinDCX perpetual, four per run; about 0.9 INR on WazirX perpetual, four per run; on Delta perpetual, about 0.12% of one contract's value plus the spread, four per run |

The first line of every run says which kind it is (`FREE run` / `PAID run`). In a paid
run, each exchange prints a line like this **before its first paid order**:

```
PAID [coindcx] ETH-INR: 2 buy-and-sells of 0.0008 ETH at the market (tests 07, 10). Estimated cost ≈ 3.06 INR (≈ 1.53 each: spread + fees + 1% TDS on the sell).
```

The estimate is worked out from the live order book and fee rates, for the tests that
run (one buy-and-sell each for 07 and 10; 08 places no order: it checks the fills 07 makes).
A perpetual exchange prints its own line from `test_perpetual_e2e.py`:

```
PAID [coindcx_perpetual] TRX-USDT: 4 open-and-closes of a 22 TRX position at the market, 5x leverage (tests 18, 19, 21). Estimated cost ≈ 0.0305 USDT ≈ 2.99 INR (≈ 0.0076 each: spread + taker fee on both legs).
```

```bash
# Check the .env without placing any order: lists the tests a command would run
pytest test/e2e_tests/ --collect-only -q
pytest test/e2e_tests/ --collect-only -q --paid

# Free tests on one exchange only (the -k name is the connector name)
pytest test/e2e_tests/ -v -k wazirx

# Paid tests on one exchange only
pytest test/e2e_tests/ -v -k wazirx --paid

# One specific free test across all exchanges
pytest test/e2e_tests/ -v -k test_01_orderbook

# One free test on one exchange
pytest test/e2e_tests/ -v -k "wazirx and test_02"

# One paid test on one exchange (test 08 needs 07 in the same run)
pytest test/e2e_tests/ -v -k "wazirx and (test_07 or test_08)" --paid

# Stop at first failure
pytest test/e2e_tests/ -v -x

# Show print/log output
pytest test/e2e_tests/ -v -s
```

Every test in `test_connector_e2e.py` and `test_perpetual_e2e.py` is marked
`@pytest.mark.free` or `@pytest.mark.paid(round_trips=N)` (N = buy-and-sells, or opens and
closes, it makes); `conftest.py` picks the tests from those marks, and stops the run if a
test has neither. A new test that places an order which can fill must be marked `paid`.
Tests 07, 08 and 10 are also marked `@pytest.mark.spot_only`: on a perpetual exchange they
show as `SKIPPED (spot only …)`.

```bash
# Only the perpetual tests (11-21), free then paid
pytest test/e2e_tests/test_perpetual_e2e.py -v
pytest test/e2e_tests/test_perpetual_e2e.py -v --paid
```

> **Important**: Run from the repo root so Python finds the `hummingbot` package.
> The `test/e2e_tests/pytest.ini` is picked up automatically as the rootdir config
> for that subdirectory, overriding the repo-level `pyproject.toml`.

---

## The 10 Tests

| # | Name | Costs money? | What it checks |
|---|---|---|---|
| 01 | `test_01_orderbook_matches_in_memory` | Free (places no order) | Order book has bids below asks; spread is positive |
| 02 | `test_02_create_order_then_fetch_by_id` | Free | `buy()` returns a client ID that appears in `in_flight_orders` |
| 03 | `test_03_active_orders_contain_created_order` | Free | Created order is listed in `in_flight_orders` |
| 04 | `test_04_cancel_order_verify_cancelled` | Free | `cancel()` removes order from `in_flight_orders` (or marks done) |
| 05 | `test_05_cancel_all_orders` | Free | `cancel_all()` clears all open orders |
| 06 | `test_06_edit_order_price_changed` | Free | `cancel()` + new `buy()` at different price reflects changed price |
| 07 | `test_07_balance_then_limit_sell_check_balance` | **Paid**: one buy-and-sell | `get_available_balance()` decreases after a limit sell is placed |
| 08 | `test_08_fetch_trades_match_in_memory` | **Paid**: places no order, but checks the fills of 07, so it runs with it | `OrderFilledEvent`s collected during the session are internally consistent |
| 09 | `test_09_last_trade_price_cache_matches_rest` | Free (places no order) | The order book's cached last-trade price is close to the REST last price |
| 10 | `test_10_websocket_balance_update_isolated` | **Paid**: one buy-and-sell | A filled order moves the cached balance through the user stream alone; the suite never calls the REST balance refresh |

Free tests place their orders **well away from the market** (configurable `BUY_PRICE_OFFSET` /
`SELL_PRICE_OFFSET`) so they do not fill. **The paid tests 07 and 10 are the exception:** they
trade at the market, and run only with `--paid`. Test 07 buys the base asset only when the account holds less than
`LIMIT_SELL_AMOUNT`, but it always ends by selling `LIMIT_SELL_AMOUNT` at the market:
when the account already holds the base asset, it sells some of yours. Test 10 buys
`LIMIT_SELL_AMOUNT` too and sells back what it bought. These fills cost real money: the
spread, the fees, and on INR sells 1% TDS, which is why `LIMIT_SELL_AMOUNT` is sized to
the exchange's minimum (see [Automatic order sizing](#automatic-order-sizing)). Teardown cancels the orders this run placed;
`cancel_all()` only touches the connector's own orders, never others on the account.

---

## Perpetual Tests (11–21)

`test_perpetual_e2e.py` runs on every enabled exchange whose connector is a derivative
(Hummingbot's own registry says which), with its own connector session. On those
exchanges the tests above run too: every order of 02–06 opens a position (it rests far
from the market, so it never fills), and 07, 08 and 10 are skipped as spot only.

| # | Name | Costs money? | What it checks |
|---|---|---|---|
| 11 | `test_11_funding_info_matches_rest` | Free (places no order) | Mark price within 1% of the order book; next funding time in the next 8 h, on the hour; rate below 1%; the cached funding info matches REST |
| 12 | `test_12_leverage_set_and_refused` | Free (places no order) | `{KEY}_LEVERAGE` is accepted; 1000x is refused and leaves the leverage unchanged (the log shows the exchange's reason, and the published maximum for reference) |
| 13 | `test_13_position_mode_oneway_only` | Free (places no order) | One-way mode is accepted with a success event; hedge, when unsupported, is refused and the mode stays one-way |
| 14 | `test_14_resting_buy_locks_margin` | Free | A resting buy locks about value ÷ leverage of the wallet (0.5–1.5×); cancelling gives it back |
| 15 | `test_15_resting_short_without_coins` | Free | A resting sell that opens a short is accepted with no coin held, locks margin, and gives it back on cancel |
| 16 | `test_16_close_only_with_no_position` | Free | A close-only limit opens nothing (refused, or left resting and cancelled: the log says which); a close-only market order does not fill |
| 17 | `test_17_positions_and_balance_match_rest` | Free (places no order) | The positions cache matches REST, no position on the pair, longs and shorts post the same collateral, the balance cache matches REST |
| 18 | `test_18_long_open_and_close` | **Paid**: one open-and-close | The position (size, side, entry ≈ fill price, leverage) arrives over the user stream and REST; a close-only close leaves it flat; the wallet moves by the fills' PnL minus fees |
| 19 | `test_19_short_open_and_close` | **Paid**: one open-and-close | The same, short |
| 20 | `test_20_fills_match_rest` | **Paid**: places no order, but checks the fills of 18 and 19 | Each fill is marked OPEN or CLOSE, pays its fee in the collateral token (USDT on CoinDCX, INR on WazirX, USD on Delta), and REST trade history agrees |
| 21 | `test_21_partial_close` | **Paid**: two open-and-closes | Opens twice the size, closes half (half is left), then the rest. The log also says whether the smaller position arrived over the user stream |

**Sizing by margin.** The fixture sets `{KEY}_LEVERAGE` (default 5) on the pair before any
order, and checks margin (value ÷ leverage) instead of coin balances. The automatic sizing
costs an open-and-close as spread + taker fee on both legs (no TDS on futures), and needs
the margin of three resting orders (test 05) or the two-size position of test 21.

**Safety net.** A pair the account already holds a position on is refused before any order:
the tests close only positions they open. When a test or the run ends, any position left
on the pair is closed with a close-only limit priced 1% through the book (CoinDCX refuses
close-only market orders), after a 0.5 s pause for released margin to settle. If that
fails, the log says `FLATTEN FAILED … CLOSE IT ON THE EXCHANGE`.

**Margin comes back late.** CoinDCX keeps a cancelled order's margin locked for some
seconds, and its own wallet reports the lower figure until then. So teardown waits up to
60 s (`_MARGIN_RELEASE_WAIT`; after cancelling several orders at once it has taken 30–43 s) for the wallet to get back to its starting figure, and logs
`Teardown: margin back after Ns`, or a warning if it never does. The release checks of 14
and 15 and the wallet check of 18, 19 and 21 wait as long, and log how long they took.

---

## Adding a New Exchange

Only `.env` changes are needed — no Python code changes:

```ini
# 1. Enable it
TEST_MYEXCHANGE=true

# 2. Set the hummingbot connector ID (must be registered in AllConnectorSettings)
MYEXCHANGE_CONNECTOR_NAME=my_exchange

# 3. Trading pair (order sizes and offsets are automatic)
MYEXCHANGE_TRADING_PAIR=ETH-USDT
# If the exchange enforces a minimum order value its trading rules don't show,
# add it to UNPUBLISHED_MIN_ORDER_VALUE in order_sizing.py, or set it here:
# MYEXCHANGE_MIN_ORDER_VALUE=10

# 4. Credentials (param names from hummingbot/connector/exchange/my_exchange/my_exchange_utils.py)
MYEXCHANGE_CRED_my_exchange_api_key=YOUR_KEY
MYEXCHANGE_CRED_my_exchange_secret_key=YOUR_SECRET
```

The test parametrization picks up every block where `TEST_{KEY}=true`
automatically on the next run. Run the free tests on it first (`-k my_exchange`); add
`--paid` only once they pass and you accept the estimated cost.

---

## How It Works Internally

### Connector lifecycle (per test session)

```
start_network()
    │
    ▼  poll connector.ready (up to CONNECTOR_READY_TIMEOUT seconds)
    │
    ├── test_01 … test_08 (share the same connector instance)
    │
    ▼
teardown: cancel() all in_flight_orders → cancel_all() → (perpetual: close any position
          on the pair, wait for the margin) → stop_network()
```

Each test file opens its own session (`open_connector()` in `test_connector_e2e.py`), so a
perpetual exchange connects twice in one run: once for 01–10, once for 11–21.

The `cx` pytest fixture is **module-scoped** so a single connector instance is
shared across all 8 tests for one exchange. This mirrors real strategy usage and
avoids re-authenticating for every test.

### Key hummingbot APIs used

| API | Notes |
|---|---|
| `connector.get_order_book(trading_pair)` | Returns `OrderBook` with `bid_entries()` / `ask_entries()` |
| `connector.buy(pair, amount, type, price)` | Synchronous; returns `client_order_id` immediately |
| `connector.sell(pair, amount, type, price)` | Same as `buy` |
| `connector.cancel(trading_pair, client_id)` | Synchronous cancel request |
| `connector.cancel_all(timeout_seconds)` | Async; returns `List[CancellationResult]` |
| `connector.in_flight_orders` | `Dict[client_id, InFlightOrder]` — live active orders |
| `connector.get_available_balance(currency)` | `Decimal` from `_account_available_balances` |
| `MarketEvent.OrderFilled` + `OrderFilledEvent` | Event system; `_FillCollector` listener attached at fixture setup |

---

## Troubleshooting

### Connector not ready within timeout

```
AssertionError: connector not ready within 60 s
```

- Verify your API key/secret are correct and have trade permissions
- Check network connectivity to the exchange
- Increase `CONNECTOR_READY_TIMEOUT` in `.env` (e.g. `120`)

### Order never appears in `in_flight_orders`

```
AssertionError: order <id> never appeared in in_flight_orders
```

- The connector may have rejected the order (insufficient balance, invalid pair)
- Increase `ORDER_PROPAGATION_WAIT` (e.g. `20`)
- Check that `TRADING_PAIR` is a valid pair on that exchange
- Ensure account has enough balance to place even a tiny order

### `KeyError: 'my_connector_name'`

The connector name in `{KEY}_CONNECTOR_NAME=` is not registered in hummingbot's
`AllConnectorSettings`. Run:

```python
from hummingbot.client.settings import AllConnectorSettings
print(list(AllConnectorSettings.get_connector_settings().keys()))
```

to see all valid connector IDs.

### `ValueError: missing credential param 'xyz'`

The `{KEY}_CRED_{param}` key names don't match what the connector expects. Check
the connector's `ConfigMap` class:

```
hummingbot/connector/exchange/{name}/{name}_utils.py
```

Look for the `ConnectorConfigMap` fields — the field names are the `{param}` values.

### `pytest-asyncio` loop errors

If you see `RuntimeError: Timeout context manager should be used inside a task` or
similar async loop errors, ensure:

1. You are running `pytest` from the **repo root** (so `test/e2e_tests/pytest.ini`
   is picked up, which sets `asyncio_mode = auto` and
   `asyncio_default_fixture_loop_scope = module`)
2. You have not added a custom `event_loop` fixture anywhere — that pattern is
   deprecated in pytest-asyncio ≥ 0.21

---

## CI Integration

Store credentials as repository secrets, then write the `.env` file in CI before
running:

```yaml
- name: Write E2E .env
  run: |
    cat > test/e2e_tests/.env << 'EOF'
    TEST_BINANCE=true
    BINANCE_CONNECTOR_NAME=binance
    BINANCE_TRADING_PAIR=ETH-USDT
    BINANCE_LIMIT_BUY_AMOUNT=0.001
    BINANCE_LIMIT_SELL_AMOUNT=0.001
    BINANCE_BUY_PRICE_OFFSET=0.80
    BINANCE_SELL_PRICE_OFFSET=1.20
    BINANCE_EDIT_PRICE_MULTIPLIER=0.78
    BINANCE_CRED_binance_api_key=${{ secrets.BINANCE_API_KEY }}
    BINANCE_CRED_binance_api_secret=${{ secrets.BINANCE_API_SECRET }}
    EOF

- name: Run E2E tests (free: no order fills)
  run: |
    conda run -n hummingbot pytest test/e2e_tests/ -v
```

That job spends nothing. A paid job (`pytest test/e2e_tests/ -v --paid`) spends real
money on every run, so add one only on purpose, e.g. as a manually triggered workflow.

Credentials exist **only** in the ephemeral `.env` file for the duration of the
job — they are never exported into the shell environment.
