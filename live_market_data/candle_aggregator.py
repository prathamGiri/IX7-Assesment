"""
1-minute OHLC candles from exchange timestamps, and CSV persistence.
"""

import asyncio
import csv
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

log = logging.getLogger("candle_aggregator")

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass
class Candle:
    instrument: str
    start: datetime
    end: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int
    trades: int
    complete: bool = True
    first_ts: datetime = field(default=None, repr=False)
    last_ts: datetime = field(default=None, repr=False)
    seen: set = field(default_factory=set, repr=False)

    @classmethod
    def from_tick(cls, tick, start, end):
        return cls(tick.instrument, start, end, tick.ltp, tick.ltp, tick.ltp, tick.ltp,
                   tick.ltq, 1, first_ts=tick.timestamp, last_ts=tick.timestamp,
                   seen={(tick.timestamp, tick.ltp, tick.ltq)})

    def add(self, tick):
        self.high = max(self.high, tick.ltp)
        self.low = min(self.low, tick.ltp)
        self.volume += tick.ltq
        self.trades += 1
        if tick.timestamp < self.first_ts:
            self.open, self.first_ts = tick.ltp, tick.timestamp
        if tick.timestamp >= self.last_ts:
            self.close, self.last_ts = tick.ltp, tick.timestamp
        self.seen.add((tick.timestamp, tick.ltp, tick.ltq))


class CandleAggregator:
    def __init__(self, interval=timedelta(minutes=1), grace=timedelta(seconds=2)):
        self.interval = interval
        self.grace = grace
        self._open = {}
        self.watermark = None
        self.duplicates = 0
        self.late = 0

    def bucket_start(self, ts):
        return ts - (ts - EPOCH) % self.interval

    def add_tick(self, tick):
        start = self.bucket_start(tick.timestamp)
        end = start + self.interval

        if self.watermark is not None and end + self.grace <= self.watermark:
            self.late += 1
            return "late", []

        key = (tick.instrument, start)
        candle = self._open.get(key)
        if candle is None:
            self._open[key] = Candle.from_tick(tick, start, end)
        elif (tick.timestamp, tick.ltp, tick.ltq) in candle.seen:
            self.duplicates += 1
            return "duplicate", []
        else:
            candle.add(tick)

        if self.watermark is None or tick.timestamp > self.watermark:
            self.watermark = tick.timestamp
        return "ok", self._close_ready()

    def _close_ready(self):
        ready = [k for k, c in self._open.items() if c.end + self.grace <= self.watermark]
        closed = [self._open.pop(k) for k in ready]
        # Stable order in the CSV: by time, then instrument.
        closed.sort(key=lambda c: (c.start, c.instrument))
        return closed

    def flush(self):
        candles = sorted(self._open.values(), key=lambda c: (c.start, c.instrument))
        for c in candles:
            c.complete = False
        self._open.clear()
        return candles

class CsvCandleWriter:
    FIELDS = ["instrument", "start", "end", "open", "high", "low", "close",
              "volume", "trades", "complete"]

    def __init__(self, path):
        self.path = Path(path)
        self._queue = asyncio.Queue()
        self._file = None
        self._task = None
        self.written = 0

    async def start(self):
        is_new = not self.path.exists() or self.path.stat().st_size == 0
        if not is_new:
            with open(self.path, newline="") as f:
                header = next(csv.reader(f), None)
            if header != self.FIELDS:
                raise ValueError(f"{self.path} has a different CSV header: {header}")

        self._file = open(self.path, "a", newline="")
        self._writer = csv.writer(self._file)
        if is_new:
            self._writer.writerow(self.FIELDS)
            self._file.flush()
        self._task = asyncio.create_task(self._run(), name="csv-writer")

    def write(self, candle):
        self._queue.put_nowait(candle)

    async def _run(self):
        while True:
            candle = await self._queue.get()
            try:
                await asyncio.to_thread(self._write_row, candle)
                self.written += 1
            except Exception:
                log.exception("failed to write candle %s", candle)
            finally:
                self._queue.task_done()

    def _write_row(self, c):
        self._writer.writerow([c.instrument, c.start.isoformat(), c.end.isoformat(),
                               c.open, c.high, c.low, c.close, c.volume, c.trades, c.complete])
        self._file.flush()

    async def close(self):
        await self._queue.join()
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        if self._file:
            self._file.close()
