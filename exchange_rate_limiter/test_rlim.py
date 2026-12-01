"""
Tests for SlidingWindowRateLimiter.
"""

import asyncio
import time

import pytest

from rlim import SlidingWindowRateLimiter


class FakeClock:
    def __init__(self):
        self.t = 0.0

    def now(self):
        return self.t

    async def sleep(self, seconds):
        self.t += max(seconds, 0)
        await asyncio.sleep(0)


def max_in_any_window(times, period):
    return max(sum(1 for x in times if t - period < x <= t) for t in times)


@pytest.mark.asyncio
async def test_sequential_calls_never_exceed_limit():
    clock = FakeClock()
    limiter = SlidingWindowRateLimiter(10, 1.0, clock=clock.now, sleep=clock.sleep)

    times = []
    for _ in range(25):
        await limiter.acquire()
        times.append(clock.now())

    assert max_in_any_window(times, 1.0) <= 10
    assert times[:10] == [0.0] * 10
    assert times[10:20] == [1.0] * 10
    assert times[20:] == [2.0] * 5


@pytest.mark.asyncio
async def test_concurrent_callers_never_exceed_limit():
    clock = FakeClock()
    limiter = SlidingWindowRateLimiter(5, 1.0, clock=clock.now, sleep=clock.sleep)
    times = []

    async def worker():
        await limiter.acquire()
        times.append(clock.now())

    await asyncio.gather(*(worker() for _ in range(30)))

    assert len(times) == 30
    assert max_in_any_window(times, 1.0) <= 5
    assert max(times) == 5.0


@pytest.mark.asyncio
async def test_cancelled_waiter_does_not_use_a_permit():
    limiter = SlidingWindowRateLimiter(1, 0.5)
    await limiter.acquire()  

    waiter = asyncio.create_task(limiter.acquire())
    await asyncio.sleep(0.05) 
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter

    assert len(limiter._sent) == 1

    start = time.monotonic()
    await limiter.acquire()
    assert time.monotonic() - start < 0.6


def test_invalid_arguments():
    with pytest.raises(ValueError):
        SlidingWindowRateLimiter(0, 1.0)
    with pytest.raises(ValueError):
        SlidingWindowRateLimiter(5, 0)
