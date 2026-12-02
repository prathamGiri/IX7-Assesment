"""
Sliding window rate limiter for sending orders to an exchange.
"""

import asyncio
import time
from collections import deque


class SlidingWindowRateLimiter:
    # perf_counter instead of monotonic: both never go backwards, but on
    # Windows (Python <= 3.12) time.monotonic only ticks every ~15.6 ms,
    # while perf_counter has sub-microsecond resolution on Windows and Linux.
    def __init__(self, max_calls, period, clock=time.perf_counter, sleep=asyncio.sleep):
        if max_calls <= 0 or period <= 0:
            raise ValueError("max_calls and period must be positive")

        self.max_calls = max_calls
        self.period = period

        self._clock = clock
        self._sleep = sleep

        self._sent = deque()

        self._lock = asyncio.Lock()

    def _evict_old(self, now):
        cutoff = now - self.period
        while self._sent and self._sent[0] <= cutoff:
            self._sent.popleft()

    async def acquire(self):
        """Wait until a request is allowed, then reserve a slot for it."""
        async with self._lock:
            while True:
                now = self._clock()
                self._evict_old(now)

                if len(self._sent) < self.max_calls:
                    self._sent.append(now)
                    return

                wait = self._sent[0] + self.period - now
                await self._sleep(wait)
