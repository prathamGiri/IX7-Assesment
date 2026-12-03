# IX7 – Quant Systems Engineering Assessment

Two independent Python modules:

| Module | Folder | What it does |
|---|---|---|
| Live Market Data | `live_market_data/` | Consumes ticks over a WebSocket from a bundled local publisher, fans them out to strategy subscribers, builds 1-minute OHLC candles from exchange timestamps and writes completed candles to CSV. |
| Exchange Rate Limiter | `exchange_rate_limiter/` | A trade order executor (place / modify / cancel) that never dispatches more than 10 actions in any rolling one-second window, across all action types, under concurrent load. |

The two modules share no code and can be run and tested on their own.

```
exchange_rate_limiter/
    rlim.py                 sliding window rate limiter
    exchange.py             simulated exchange (records actions to CSV)
    executor.py             order executor + demo
    test_rlim.py, test_executor.py
live_market_data/
    publisher.py            local WebSocket tick publisher
    market_data.py          feed, validation, distribution, service + demo
    candle_aggregator.py    OHLC candles + CSV writer
    test_market_data.py
```

---

## Setup

**Requirements:** Python 3.11 or later (developed on 3.12, Windows 11). Works on Windows and Linux. No database, API key or network access is needed; everything runs on localhost.

```bash
python -m venv .venv
# Windows:  .venv\Scripts\activate
# Linux:    source .venv/bin/activate
pip install -r requirements.txt
```

Dependencies (pinned in `requirements.txt`):

| Package | Version | Used for |
|---|---|---|
| websockets | 17.4 | WebSocket client and the local publisher (market data only) |
| pytest | 9.2.0 | tests |
| pytest-asyncio | 1.5.0 | async tests |

The rate limiter uses only the standard library.

---

## Running

### Exchange Rate Limiter

```bash
python exchange_rate_limiter/executor.py
```

Three producer "strategies" run at the same time. Each one places 4 orders, modifies 3 and cancels 3 (the example from the brief), giving 30 actions in a burst. Every dispatched action is written to `exchange_rate_limiter/dispatched_actions.csv`.

### Live Market Data

The publisher and the client are separate programs, like a real feed. In two terminals:

```bash
python live_market_data/publisher.py --speed 30
python live_market_data/market_data.py
```

Stop with Ctrl+C. You can also stop and restart the publisher while the client runs to see it reconnect.

To run everything in one command, for a fixed time:

```bash
python live_market_data/market_data.py --embedded-publisher --duration 20
```

Candles go to `live_market_data/candles.csv` (change with `--csv`).

`--speed 30` makes the publisher's exchange clock run 30× faster than real time, so a 1-minute candle completes every 2 real seconds. The candles are still real 1-minute candles in exchange time.

Publisher options: `--host`, `--port` (default 8765), `--rate` (ticks per real second, default 20), `--speed`, `--seed`.

---

## Tests

```bash
python -m pytest exchange_rate_limiter -v
python -m pytest live_market_data -v
```

Or `python -m pytest` from the project root for both. The full suite takes about 7 seconds. Some rate limiter tests use the real 1-second window on purpose.

What is covered:

- **Rate limiter:**
  - The limit under sequential and concurrent callers, using a fake clock so the timing is exact.
  - A cancelled waiter does not use up a permit.
  - 5 concurrent producers × 10 actions never exceed 10 in any rolling second, checked from the exchange CSV.
  - Place, modify and cancel share one limit.
  - Actions reach the exchange in request order.
  - An invalid modify or cancel is rejected without using a permit.
  - Queue full.
  - Shutdown with and without draining.
- **Market data:**
  - Tick validation.
  - OHLCV values and the interval boundary (09:15:59.999 vs 09:16:00.000).
  - Candle closing with a grace period.
  - Out-of-order, duplicate and late ticks.
  - Independent instruments.
  - CSV header and append, and refusal of a mismatched header.
  - Routing ticks to the right subscribers, and a slow subscriber dropping without hurting others.
  - End to end over a real local WebSocket, a reconnect after the server drops the connection, and the publisher's output.

---

## Example output

### Exchange Rate Limiter

```
30 actions dispatched in 2.02s -> dispatched_actions.csv

second  PLACE  MODIFY  CANCEL  total
     0     10       0       0     10
     1      2       8       0     10
     2      0       1       9     10

max actions in any rolling 1s window: 10 (limit 10)
```

`dispatched_actions.csv`:

```
seq,action,order_id,instrument,side,qty,price,dispatched_at,monotonic
1,PLACE,2a487ce06a2a,INFY,BUY,10,100,2026-12-02T19:45:18.775+00:00,121861.378077
2,PLACE,578a76fccd7a,INFY,BUY,10,101,2026-12-02T19:45:18.775+00:00,121861.378112
...
10,PLACE,72731d31ca0a,RELIANCE,BUY,10,101,2026-12-02T19:45:18.775+00:00,121861.378177
11,PLACE,e10b74cd9516,RELIANCE,BUY,10,102,2026-12-02T19:45:19.781+00:00,121862.383753
```

The 11th action is dispatched 1.0057 s after the 1st: the full window plus the 5 ms safety margin.

### Live Market Data

```
... market_data [momentum] INFY 1506.10 crossed above SMA20 1503.03
... market_data [watcher] RELIANCE 2502.60 crossed above SMA20 2500.32

messages 102, invalid 2, connects 1
duplicates 2, late 0
candles written 12 -> live_market_data/candles.csv
strategy momentum: dropped 0 ticks
strategy watcher: dropped 0 ticks
```

`candles.csv`:

```
instrument,start,end,open,high,low,close,volume,trades,complete
HDFCBANK,2026-12-02T19:38:00+00:00,2026-12-02T19:39:00+00:00,1598.9,1600.15,1595.55,1599.3,605,11,True
INFY,2026-12-02T19:38:00+00:00,2026-12-02T19:39:00+00:00,1500.05,1500.3,1499.85,1499.85,124,3,True
```

The "invalid" and "duplicates" counts come from the publisher, which deliberately sends some bad, repeated and swapped messages.

---

## Why asyncio

Both problems are I/O-bound: waiting on a socket, waiting for the next rate-limit window. Neither is CPU-bound. asyncio runs everything on one thread, so shared state (the open candles, the limiter's timestamp list, the order book) is only ever touched by one piece of code at a time. Every `await` is a visible point where other code can run. That makes concurrency bugs much easier to reason about than with threads and locks everywhere.

The one place blocking work happens, writing candle rows to disk, is moved to a worker thread (`asyncio.to_thread`).

---

## Exchange Rate Limiter

### How it works

```
producers --place/modify/cancel--> bounded FIFO queue --> one dispatcher
     --> SlidingWindowRateLimiter.acquire() --> SimulatedExchange.send() --> CSV row
```

### Components

| Component | File | Responsibility |
|---|---|---|
| `SlidingWindowRateLimiter` | `rlim.py` | Hands out at most N permits in any rolling window. FIFO for waiters. |
| `OrderExecutor` | `executor.py` | Public API (`place_order`, `modify_order`, `cancel_order`), local order state, the queue, the dispatcher, shutdown. |
| `SimulatedExchange` | `exchange.py` | Only records each dispatched action and its timestamp to CSV, as the brief asks. |

### Design decisions

- **Sliding window log, not a token bucket.** The limiter keeps the timestamps of the last 10 permits in a `deque`. A new action is allowed only if fewer than 10 fall inside the last window; otherwise it waits until the oldest one expires.
  - This matches "10 in *any* rolling second" exactly.
  - A token bucket is O(1), but with a burst allowance it can let more than 10 through across a window boundary, which the brief forbids.
  - Memory is just 10 timestamps.
- **One limiter for every action type.** Place, modify and cancel all go through the same `acquire()`, which is what makes the limit collective.
- **One dispatcher instead of a worker pool.**
  - The bottleneck is the exchange limit, so extra workers can't dispatch any faster.
  - A single dispatcher sends actions in exactly the order they were requested, so a cancel can never overtake an earlier modify of the same order.
  - The dispatcher hands each send to its own task, so a slow exchange response would never delay the next dispatch.
- **Producers don't block each other.** A producer puts its action on the queue and only waits for its own action to be dispatched. Many producers can call the API at once; once the limit is hit, extra actions simply wait in the queue for the next window.
- **The limiter's lock is held while waiting.** When the window is full nobody can send anyway, so waking every waiter would only make them compete (a thundering herd). `asyncio.Lock` serves waiters in arrival order, which gives fairness.
- **Local validation before spending a permit.**
  - Modifying or cancelling an unknown or already-cancelled order raises `ValueError` immediately, so a request the exchange would reject never uses up one of the 10 slots.
  - Order state is updated when the action is queued, so "cancel right after modify" works before either has gone out.
- **`asyncio.shield` on the wait.** Once accepted, an action is always dispatched. If the producer's task gets cancelled, that must not quietly un-send the action, or our order state would no longer match what the exchange was told.
- **Bounded queue with fail-fast.** `QueueFullError` tells a runaway producer to back off, instead of building an ever-growing backlog of stale orders.
- **Safety margin (5 ms).** The executor's window is 1.005 s rather than 1 s.
  - Taking a permit and the exchange stamping the request are separate moments, and the gap between them is not constant.
  - Without a margin, the 1st and 11th actions could be stamped a hair under a second apart.
  - It costs about 0.5% of throughput.
- **Clock: `time.perf_counter`, not `time.monotonic`.**
  - Both are monotonic, so a system clock change can't break the timing.
  - On Windows with Python ≤ 3.12, `time.monotonic` only ticks every ~15.6 ms, which is coarser than the safety margin. `perf_counter` has sub-microsecond resolution on both Windows and Linux.
  - The CSV's `monotonic` column holds this clock, and the tests check the limit against it. `dispatched_at` is UTC wall-clock time for people to read.
- **Graceful shutdown.**
  - `shutdown(drain=True)` dispatches everything already queued, still at the limit.
  - `drain=False` fails queued actions with `ExecutorClosedError`.
  - Either way, no producer is left waiting forever.

### Assumptions

- The limit is enforced at dispatch time, within a single process. Several processes sharing one exchange account would need a shared limiter, for example a lock file or a small local service.
- The simulated exchange only records requests. It does not fill, reject or acknowledge orders.
- `place_order` returns once the action has been dispatched, not once the exchange confirms it.

### Performance

- `acquire()` is amortised O(1): each timestamp is appended once and popped once.
- The dispatcher sleeps exactly until the next slot frees up. It never polls.
- Throughput is the limit itself: 10 actions per second, with the window filled immediately when a burst arrives.

---

## Live Market Data

### How it works

```
publisher.py --WebSocket--> MarketDataFeed --parse_tick--> MarketDataService.on_tick
                                                   |-> CandleAggregator --> CsvCandleWriter (task + worker thread)
                                                   |-> Distributor --> per-strategy queue --> strategy task
```

The module is split into three files:

- **`publisher.py`:** the stand-in exchange.
- **`market_data.py`:** everything about receiving and distributing ticks.
- **`candle_aggregator.py`:** candles and CSV.

The aggregator knows nothing about WebSockets or strategies. It only needs objects with `instrument`, `timestamp`, `ltp` and `ltq`, so it can be tested with hand-made ticks and reused with a different feed.

### Components

| Component | File | Responsibility |
|---|---|---|
| `TickPublisher` | `publisher.py` | Local WebSocket server. Random-walk ticks for INFY, TCS, RELIANCE, HDFCBANK. Injects duplicates, swapped ticks and malformed messages. |
| `parse_tick` / `Tick` | `market_data.py` | Validates one message into an immutable `Tick`. |
| `MarketDataFeed` | `market_data.py` | The one upstream connection, with reconnect and backoff. |
| `Distributor` / `Subscription` | `market_data.py` | Routes ticks to strategies by instrument. Each strategy has its own bounded queue. |
| `MarketDataService` | `market_data.py` | Wires the pieces together. Handles startup and shutdown order. |
| `sample_strategy` | `market_data.py` | Example subscriber: logs moving-average crossings. |
| `CandleAggregator` / `Candle` | `candle_aggregator.py` | 1-minute OHLCV per instrument, from exchange timestamps. |
| `CsvCandleWriter` | `candle_aggregator.py` | Appends candles to CSV without blocking the feed. |

### Ingestion

- **Validation.** A message must be a JSON object with:
  - a non-empty `instrument`;
  - an ISO-8601 `timestamp` **with a timezone** (converted to UTC);
  - a positive, finite numeric `ltp`;
  - a positive integer `ltq`.

  Invalid messages are counted and skipped; they never stop the feed. A timestamp without a timezone is rejected, because we couldn't tell which minute it belongs to.
- **Reconnect.** On a refused connection, a dropped connection or the server closing, the feed waits and reconnects with exponential backoff (0.5 s, 1 s, 2 s … capped at 10 s) and ±20% jitter. The backoff resets after a successful connection.
  - Strategies stay subscribed across reconnects, and open candles are kept.
  - Ticks sent while we were disconnected are lost; the publisher has no replay.
- **Nothing slow in the receive loop.** For each message the loop parses it, updates one candle and puts the tick on a few queues. All of that is in memory and O(1). Strategies and disk writes sit behind queues.

### Distribution

- **One upstream connection, one parse per message.** All strategies share the same feed, and every interested strategy receives the same immutable `Tick` object, never a copy.
- **Routing by instrument.** The distributor keeps a map from instrument to subscriptions, so a tick only visits strategies that asked for it.
- **Slow consumers drop their oldest tick.** Each strategy has a bounded queue. If it falls behind and the queue is full, its oldest tick is dropped and counted.
  - For live prices the newest data matters most.
  - Blocking would let one slow strategy stall the feed for everyone.
  - Dropping the newest tick would leave the strategy acting on stale prices.
- **Duplicates are not forwarded.** They are the same trade sent twice. Late ticks are real trades, just too late for candles, so strategies still receive them.

### Candle aggregation

- **Buckets come from exchange time.** `start = timestamp floored to the minute`, with the interval `[09:15:00.000, 09:16:00.000)`. Flooring uses `timedelta` arithmetic (whole microseconds), so there are no float rounding errors at the boundary. The local clock is never used.
- **Open and close by trade time, not arrival order.** Open is the earliest trade by timestamp and close is the latest, so an out-of-order tick inside the minute still lands correctly. High, low, volume and trades always include it.
- **When does a candle close? A watermark with a grace period.**
  - The watermark is the latest exchange timestamp seen on the feed, across all instruments.
  - A candle closes once the watermark passes its end plus `grace` (2 s).
  - So a tick for 09:15:59 that arrives just after a 09:16:00 tick is still counted.
  - Because the watermark is feed-wide, a quiet instrument's candle closes even if that instrument stops trading, without any local timer.
- **Late ticks.** A tick whose candle has already closed is counted as `late` and dropped. A candle already written is never rewritten.
- **Duplicates.** The feed has no trade ID, so a tick with the same instrument, timestamp, price and quantity as one already in the open candle is treated as a resend and ignored.
  - Trade-off: two genuinely identical trades in the same millisecond would be merged.
  - With a trade ID from the exchange this would be exact.
- **Minutes with no trades produce no candle.** This avoids inventing flat candles; filling gaps is easy downstream if needed.

### CSV persistence

- **Schema:** `instrument,start,end,open,high,low,close,volume,trades,complete`. Times are ISO-8601 UTC.
- **File handling:**
  - If the file is new, the header is written.
  - If it exists with the same header, rows are appended, so restarts don't wipe earlier candles.
  - If the header is different, the writer refuses to start rather than corrupt the file.
- **Non-blocking writes.** `write()` only queues the candle. A writer task does the write and flush in a worker thread, so a slow disk can't pause tick processing. Only that one task touches the file, so no lock is needed.
- **Flush per candle.** Candles arrive about once a minute per instrument, so flushing each one is cheap, and a crash loses nothing that has already closed.
- **Graceful shutdown (Ctrl+C or `--duration`):**
  1. Stop the feed.
  2. Write the candles that are still open, with `complete=False`, so data isn't silently lost and readers can tell them apart.
  3. Wait for the writer queue to empty.
  4. Close the file.

### Assumptions

- Exchange timestamps from one feed are roughly in order (within the 2 s grace period). A badly wrong timestamp far in the future would move the watermark and close candles early. A production version would sanity-check timestamps against the watermark.
- One feed for all instruments. Subscribing to instruments upstream is not modelled; the publisher sends everything.

### Performance

- Per tick: one JSON parse, one dictionary lookup and update, then one queue put per interested strategy. No copying, no locks, no disk.
- Closing candles checks the open candles (about 2 per instrument) after each tick. That's trivial at this scale.
- Memory is bounded: one or two open candles per instrument, plus the strategy queues, which have a maximum size.
- CPU work and disk I/O are kept off the receive path, so ingestion keeps pace with the socket.
