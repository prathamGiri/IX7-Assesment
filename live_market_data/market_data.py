"""
Live market data module.
"""

import argparse
import asyncio
import json
import logging
import math
import random
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake

from candle_aggregator import CandleAggregator, CsvCandleWriter

log = logging.getLogger("market_data")

@dataclass(frozen=True, slots=True)
class Tick:
    instrument: str
    timestamp: datetime
    ltp: float
    ltq: int


def parse_tick(raw):
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        raise ValueError("not valid JSON") from None
    if not isinstance(data, dict):
        raise ValueError("message is not a JSON object")

    instrument = data.get("instrument")
    if not isinstance(instrument, str) or not instrument:
        raise ValueError("instrument must be a non-empty string")

    ts = data.get("timestamp")
    if not isinstance(ts, str):
        raise ValueError("timestamp must be a string")
    try:
        timestamp = datetime.fromisoformat(ts)
    except ValueError:
        raise ValueError(f"bad timestamp {ts!r}") from None
    if timestamp.tzinfo is None:
        raise ValueError("timestamp has no timezone")
    timestamp = timestamp.astimezone(timezone.utc)

    ltp = data.get("ltp")
    if isinstance(ltp, bool) or not isinstance(ltp, (int, float)) or not math.isfinite(ltp) or ltp <= 0:
        raise ValueError("ltp must be a positive number")

    ltq = data.get("ltq")
    if isinstance(ltq, bool) or not isinstance(ltq, int) or ltq <= 0:
        raise ValueError("ltq must be a positive integer")

    return Tick(instrument, timestamp, float(ltp), ltq)


class Subscription:
    """One strategy's mailbox. Read it with `async for tick in subscription`."""

    def __init__(self, name, instruments, maxsize):
        self.name = name
        self.instruments = frozenset(instruments)
        self.queue = asyncio.Queue(maxsize=maxsize)
        self.dropped = 0

    def offer(self, tick):
        if self.queue.full():
            self.queue.get_nowait()
            self.dropped += 1
        self.queue.put_nowait(tick)

    def __aiter__(self):
        return self

    async def __anext__(self):
        return await self.queue.get()


class Distributor:
    def __init__(self):
        self._by_instrument = {}

    def subscribe(self, name, instruments, maxsize=1000):
        sub = Subscription(name, instruments, maxsize)
        for inst in sub.instruments:
            self._by_instrument.setdefault(inst, []).append(sub)
        return sub

    def unsubscribe(self, sub):
        for inst in sub.instruments:
            subs = self._by_instrument.get(inst, [])
            if sub in subs:
                subs.remove(sub)

    def publish(self, tick):
        for sub in self._by_instrument.get(tick.instrument, ()):
            sub.offer(tick)


class MarketDataFeed:

    def __init__(self, url, on_tick, initial_backoff=0.5, max_backoff=10.0):
        self.url = url
        self.on_tick = on_tick
        self.initial_backoff = initial_backoff
        self.max_backoff = max_backoff
        self.received = 0
        self.invalid = 0
        self.connects = 0

    async def run(self):
        backoff = self.initial_backoff
        while True:
            try:
                async with connect(self.url, proxy=None, open_timeout=5) as ws:
                    self.connects += 1
                    log.info("connected to %s", self.url)
                    backoff = self.initial_backoff
                    async for raw in ws:
                        self.received += 1
                        try:
                            tick = parse_tick(raw)
                        except ValueError as e:
                            self.invalid += 1
                            log.debug("dropped invalid message (%s): %r", e, raw)
                            continue
                        self.on_tick(tick)
                log.warning("server closed the connection")
            except (OSError, ConnectionClosed, InvalidHandshake) as e:
                log.warning("connection problem: %s", e)
                
            delay = backoff * random.uniform(0.8, 1.2)
            log.info("reconnecting in %.1fs", delay)
            await asyncio.sleep(delay)
            backoff = min(backoff * 2, self.max_backoff)



class MarketDataService:
    def __init__(self, url, csv_path, interval=timedelta(minutes=1),
                 grace=timedelta(seconds=2), initial_backoff=0.5):
        self.aggregator = CandleAggregator(interval, grace)
        self.writer = CsvCandleWriter(csv_path)
        self.distributor = Distributor()
        self.feed = MarketDataFeed(url, self.on_tick, initial_backoff=initial_backoff)
        self._feed_task = None

    async def start(self):
        await self.writer.start()
        self._feed_task = asyncio.create_task(self.feed.run(), name="market-data-feed")

    def on_tick(self, tick):
        status, closed = self.aggregator.add_tick(tick)
        for candle in closed:
            self.writer.write(candle)
        if status != "duplicate":
            self.distributor.publish(tick)

    async def stop(self):
        if self._feed_task:
            self._feed_task.cancel()
            await asyncio.gather(self._feed_task, return_exceptions=True)
        for candle in self.aggregator.flush():
            self.writer.write(candle)
        await self.writer.close()



async def sample_strategy(name, subscription, window=20):
    prices = {}
    above = {}
    async for tick in subscription:
        p = prices.setdefault(tick.instrument, deque(maxlen=window))
        p.append(tick.ltp)
        if len(p) < window:
            continue
        sma = sum(p) / window
        is_above = tick.ltp > sma
        if above.get(tick.instrument) != is_above:
            above[tick.instrument] = is_above
            log.info("[%s] %s %.2f crossed %s SMA%d %.2f", name, tick.instrument, tick.ltp,
                     "above" if is_above else "below", window, sma)


async def main():
    parser = argparse.ArgumentParser(description="Live market data module")
    parser.add_argument("--url", default="ws://127.0.0.1:8765")
    parser.add_argument("--csv", default=str(Path(__file__).with_name("candles.csv")))
    parser.add_argument("--duration", type=float, default=None,
                        help="stop after N seconds (default: run until Ctrl+C)")
    parser.add_argument("--embedded-publisher", action="store_true",
                        help="also start the local publisher in this process (speed 30x)")
    args = parser.parse_args()

    publisher = None
    if args.embedded_publisher:
        from publisher import TickPublisher
        publisher = TickPublisher(port=0, speed=30)
        await publisher.start()
        args.url = f"ws://127.0.0.1:{publisher.port}"

    service = MarketDataService(args.url, args.csv)
    subs = [
        service.distributor.subscribe("momentum", ["INFY", "TCS"]),
        service.distributor.subscribe("watcher", ["INFY", "TCS", "RELIANCE", "HDFCBANK"], maxsize=50),
    ]
    await service.start()
    strategies = [asyncio.create_task(sample_strategy(s.name, s)) for s in subs]

    try:
        if args.duration:
            await asyncio.sleep(args.duration)
        else:
            await asyncio.Event().wait()
    finally:
        for t in strategies:
            t.cancel()
        await asyncio.gather(*strategies, return_exceptions=True)
        await service.stop()
        if publisher:
            await publisher.stop()

        feed, agg = service.feed, service.aggregator
        print(f"\nmessages {feed.received}, invalid {feed.invalid}, connects {feed.connects}")
        print(f"duplicates {agg.duplicates}, late {agg.late}")
        print(f"candles written {service.writer.written} -> {args.csv}")
        for s in subs:
            print(f"strategy {s.name}: dropped {s.dropped} ticks")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass