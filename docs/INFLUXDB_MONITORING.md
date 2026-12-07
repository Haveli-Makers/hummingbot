# InfluxDB monitoring: hummingbot

Hummingbot writes monitoring data to InfluxDB 3. The api-server reads it back and serves it under `/metrics`, and
the dashboard draws it. This file covers the hummingbot side: what it writes, how to turn it on, and the account
monitor. The api-server and dashboard repos each have their own `INFLUXDB_MONITORING.md`.

## Why InfluxDB

Before, a bot's data reached the api-server over MQTT, and the api-server kept only the latest values: the last
heartbeat and the latest performance. Market data was sampled into Postgres every 15 minutes. Nothing could answer
"was the bot up all night?", "when did it hang?" or "where were its orders against the price?".

A proof of concept in November 2026 tried InfluxDB 3 Core (free, open source, queried with SQL). Four days of three
bots came to 2.7 million rows in 78 MB, queries took 23–65 ms, and InfluxDB used about 0.5 GB of memory. The team
then decided:

- InfluxDB 3 Core runs next to the api-server, one per environment, reachable only from that machine. Data is kept
  14 days.
- Hummingbot writes straight to InfluxDB. MQTT stays for bot commands only.
- The api-server serves the data and the dashboard draws it.
- Monitoring is per exchange account first: an account monitor (a bot that never trades) records an account's
  balances, open orders, fills and market data. Bot-level data is still written; its dashboard page is hidden for now.

## How the pieces fit

```
bot (any strategy) ──┐
                     ├──> InfluxDB 3 (api-server's compose, 127.0.0.1:8181) ──> api-server /metrics ──> dashboard
account monitor ─────┘
```

## Turning it on

Monitoring is on only when both `INFLUXDB_URL` and `INFLUXDB_TOKEN` are set in the bot's environment.
`INFLUXDB_DATABASE` is optional (default `hbot`). Bots deployed by the api-server get all three automatically when
the api-server has monitoring on. To run a bot by hand on the api-server's machine:

```bash
export INFLUXDB_URL=http://localhost:8181 INFLUXDB_DATABASE=hbot INFLUXDB_TOKEN=$(docker exec hummingbot-influxdb sh -c 'cat "$INFLUXDB3_ADMIN_TOKEN_FILE"' | python -c "import json,sys; print(json.load(sys.stdin)['token'])")
./start
```

When a strategy starts, the log says `Bot monitoring: writing to InfluxDB at http://localhost:8181 (database hbot)`.

## What every bot writes (the bot sink)

`InfluxDBSink` in `hummingbot/remote_iface/influxdb.py` starts and stops with the strategy (`TradingCore`). Every row
is tagged `bot=<instance_id>` from `conf_client.yml`.

| Table | When | What |
|---|---|---|
| `bot_heartbeat` | strategy loop every 1 s, a background thread every 5 s | The loop's beat stops when it freezes while the thread's keeps going: that is how a hang is told from a crash |
| `bot_lifecycle` | at start, and at a clean stop | `started`, `stopped` |
| `bot_price` | every 1 s, per market | best bid, best ask, mid |
| `open_order` | every 5 s | one row per open order of the bot |
| `order_event` | on each order event | created, partially_filled, filled, cancelled, failed, expired |
| `controller_performance` | every 5 s (V2 strategies) | PnL and volume per controller |
| `grid_state`, `grid_level` | every 5 s (grid controllers) | written when a controller's `get_custom_info()` returns `{"reference_price": ..., "levels": [{"id", "side", "price", "amount", "state", "order_id"}]}` |

The sink can't block or crash the bot. Rows are buffered and written in 1-second batches. While InfluxDB is
unreachable, the newest 50,000 rows are kept and a warning is logged at most once a minute.

## The account monitor

`scripts/account_monitor.py` is a bot that never places or cancels an order. It holds one exchange account's API keys
and records the whole account, whatever acts on it: any bot on that account, or a person. Stopping it cancels
nothing, because hummingbot only cancels orders a strategy placed itself.

It reads the account in one of two ways:
- **From the account's private stream**, where the connector passes it on (`add_account_stream_listener`; CoinDCX
  and WazirX do). Every order, trade and balance change of the account is written as it arrives, including other
  bots' orders. On WazirX a trade instead has REST read at once, and the fill is written from the trade history, with
  the TDS the stream leaves out. REST is read in full at the start, after the stream reconnects (messages sent while
  it was down are lost), and every `rest_check_interval` as a check. A read the stream asks for (a reconnect, a WazirX
  trade) starts at least 5 s after the last one, so a busy account doesn't have REST read every second.
- **Over REST alone** for other exchanges, every `update_interval`. Order changes are found by comparing reads.

Its config, in `conf/scripts/<name>.yml`:

| Field | Default | Meaning |
|---|---|---|
| `account_name` | `coindcx-main` | The account's name on the dashboard (letters, digits, `.`, `_`, `-`) |
| `exchange` | `coindcx` | The connector |
| `trading_pairs` | `ETH-INR` | Comma-separated pairs for orders and market data |
| `update_interval` | `5` | Without an account stream: seconds between REST reads of balances, open orders and fills |
| `rest_check_interval` | `60` | With an account stream: seconds between the REST reads that check it |
| `market_data_interval` | `1` | Seconds between order book checks; a row is written when the book changed |
| `fills_lookback_hours` | `24` | How far back it reads fills when it starts |

To run it:
1. `connect <exchange>` once. For an IP-bound CoinDCX key, give the proxy URL when `connect` asks for it.
2. Set the `INFLUXDB_*` variables as above, then `./start`.
3. `start --script account_monitor.py --conf <name>.yml`. `status` then shows how it reads the account, its last REST
   read and any errors.

What it writes (`hummingbot/remote_iface/account_monitor.py`), every row tagged `account` and `exchange`:

| Table | What |
|---|---|
| `account_balance` | total and available per asset: on every balance message, and for every asset at each REST read. An asset that empties gets one zero row. |
| `account_order` | a row each time an order of a watched pair is seen to change: seen open, filled in part, repriced, closed. Fields `order_id`, `client_order_id`, `status`, `price`, `amount`, `filled`, `avg_price`, `created_ms`, `source` (stream, rest or refresh); tags `pair` and `side`. A closed order has the exchange's status (filled, cancelled, ...), or `closed` when a REST read no longer lists it. An order still open after 30 minutes gets a refresh row. |
| `account_fill` | each trade, from the stream (with its fee) or the REST trade history, at the trade's own time: `order_id`, `price`, `amount`, `quote_amount` and `fee`, and where the exchange gives them `fee_asset`, `tds` and `tds_asset` (the tax WazirX withholds on sales); tags `pair`, `side` and `trade_id`. Writing it again overwrites it, so nothing is counted twice. |
| `account_update` | one row per REST read: what worked, counts, errors, `mode` (stream or rest), and the stream messages and reconnects since the previous read |
| `market` | when the order book changes, and at least every 10 s: best bid and ask, mid, spread, depth within 1% of mid, seconds since the book last changed (`source=account_monitor`) |

A busy account means many rows. The production CoinDCX account sends about 4 to 7 order and 2 to 3 balance messages a
second: 0.5 to 0.9 million rows a day. If that ever weighs on InfluxDB, order rows can be capped at one per order per
second.

Exchange support:
- The account stream needs the connector's `add_account_stream_listener()`, which CoinDCX and WazirX have.
- Open orders need the connector's `get_open_orders()`, listing every open order of the account. CoinDCX spot and
  WazirX have it (tested; WazirX's "wait" and "idle" are written as open, partially_filled and untriggered). CoinDCX
  perpetual and NDAX have it too, but haven't been tried with the monitor. Any other status of a listed order is
  written as open (or partially_filled once part of it has filled).
- Fills need the account's trade history. Best is `get_account_fills(since_ms)`: every fill since then, complete,
  with its fee asset and TDS (WazirX; it pages back through myTrades, 1000 at a time). Otherwise
  `get_all_account_trades()`, read a page at a time: CoinDCX, CSX, CoinSwitch, Zebpay and CoinEx have it.
- Balances need `_update_balances()` to raise when the read fails (CoinDCX and WazirX do), or a failed read is
  written as if the old balances were new. Market data works with any connector.

## Things to know

- **Reads share the key's rate limits.** The monitor's reads count against the same key as anything else using it.
  Use a read-only key if the exchange offers one, and keep `update_interval` at 5 s or more.
- **Never trade with a monitoring account's keys.** While `conf/connectors/<exchange>.yml` holds a production
  account's keys, any strategy started on that exchange trades on that account.
- **The token is an admin token.** InfluxDB 3 Core has no scoped tokens. Keep InfluxDB on the private machine or
  network, and the token out of shared files.
- **One name per bot.** Rows are tagged with `instance_id`, so two bots with the same one mix their data.

## Files and tests

- `hummingbot/remote_iface/influxdb.py`: settings, line protocol, the writer and the bot sink.
- `hummingbot/remote_iface/account_monitor.py` and `scripts/account_monitor.py`: the account monitor.
- `hummingbot/core/trading_core.py`: starts and stops the sink with the strategy.
- `hummingbot/connector/exchange/coindcx/coindcx_exchange.py`: `add_account_stream_listener()`, `get_open_orders()`,
  and the REST check every 60 s while the private stream is up (`REST_CHECK_INTERVAL`).
- `hummingbot/connector/exchange/wazirx/wazirx_exchange.py`: `add_account_stream_listener()`, `get_open_orders()`,
  `get_account_fills()`, `_update_balances()` that raises, and the REST check every 60 s while the account stream is
  up. The streams themselves are in `wazirx_api_order_book_data_source.py` (order books and trades) and
  `wazirx_api_user_stream_data_source.py` (the account).
- Tests:
  - `test/hummingbot/remote_iface/test_influxdb.py`
  - `test/hummingbot/remote_iface/test_account_monitor.py`
  - `test/hummingbot/connector/exchange/wazirx/test_wazirx_account_data.py`
  - `test/hummingbot/connector/exchange/wazirx/test_wazirx_account_stream.py` (the account stream listener, fills read
    before the order update that showed them, messages that come before an order's id)
  - `test/hummingbot/connector/exchange/wazirx/test_wazirx_user_stream_data_source.py` and
    `test_wazirx_api_order_book_data_source.py` (the streams: subscriptions, pings, reconnects, the REST backup)
  - `test/hummingbot/core/test_trading_core.py`
  - `test/hummingbot/connector/exchange/coindcx/test_coindcx_open_orders.py`
  - `test/hummingbot/connector/exchange/coindcx/test_coindcx_stream_parsing.py` (the account stream listener and the
    REST check)

## Troubleshooting

| You see | Why, and what to do |
|---|---|
| No "Bot monitoring: writing to InfluxDB" line | `INFLUXDB_URL` or `INFLUXDB_TOKEN` isn't set in that terminal |
| "InfluxDB at … is unreachable" | Wrong URL, or the api-server's InfluxDB isn't running (`make monitoring` in the api-server) |
| "InfluxDB answered HTTP 401" | Wrong token. Wiping InfluxDB's volume makes a new one, so export it again. |
| Errors in the account monitor's `status` | The exchange refused a read (keys, proxy, rate limit). The dashboard shows the same error. |
