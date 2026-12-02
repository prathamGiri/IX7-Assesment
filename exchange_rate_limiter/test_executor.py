"""
Tests for OrderExecutor and SimulatedExchange.
"""

import asyncio
import csv

import pytest
from exchange import SimulatedExchange
from executor import (
    ExecutorClosedError,
    OrderExecutor,
    QueueFullError,
    max_actions_in_rolling_window,
)

def read_rows(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def times_of(rows):
    return [float(r["monotonic"]) for r in rows]


@pytest.mark.asyncio
async def test_concurrent_producers_never_exceed_10_per_second(tmp_path):
    # The real limit: 5 producers firing 10 placements each at the same time.
    path = tmp_path / "actions.csv"
    exchange = SimulatedExchange(path)

    async def producer(ex, name):
        await asyncio.gather(*(ex.place_order(name, "BUY", 1, 100.0) for _ in range(10)))

    async with OrderExecutor(exchange) as ex:
        await asyncio.gather(*(producer(ex, f"SYM{i}") for i in range(5)))
    exchange.close()

    times = times_of(read_rows(path))
    assert len(times) == 50
    assert max_actions_in_rolling_window(times, 1.0) <= 10
    # The 11th action was pushed into the next window.
    assert times[10] - times[0] >= 1.0


@pytest.mark.asyncio
async def test_place_modify_cancel_share_one_limit(tmp_path):
    # Smaller numbers to keep the test fast: 5 actions per 0.2s.
    path = tmp_path / "actions.csv"
    exchange = SimulatedExchange(path)

    async with OrderExecutor(exchange, max_actions=5, period=0.2) as ex:
        ids = await asyncio.gather(*(ex.place_order("INFY", "BUY", 10, 100.0) for _ in range(4)))
        # 3 modifies and 3 cancels requested together, on top of the 4 placements.
        await asyncio.gather(*(ex.modify_order(i, price=101.0) for i in ids[:3]),
                             *(ex.cancel_order(i) for i in ids[1:]))
    exchange.close()

    rows = read_rows(path)
    kinds = [r["action"] for r in rows]
    assert kinds.count("PLACE") == 4
    assert kinds.count("MODIFY") == 3
    assert kinds.count("CANCEL") == 3
    # All three types counted together against the same limit of 5.
    assert max_actions_in_rolling_window(times_of(rows), 0.2) <= 5


@pytest.mark.asyncio
async def test_actions_are_dispatched_in_request_order(tmp_path):
    path = tmp_path / "actions.csv"
    exchange = SimulatedExchange(path)

    async with OrderExecutor(exchange, max_actions=3, period=0.1) as ex:
        order_id = await ex.place_order("TCS", "SELL", 5, 50.0)
        # Several modifies and then a cancel on the same order, all queued at
        # once while the limiter is busy. The exchange must see them in order.
        await asyncio.gather(*(ex.modify_order(order_id, price=50.0 + i) for i in range(1, 7)),
                             ex.cancel_order(order_id))
    exchange.close()

    rows = read_rows(path)
    assert [r["action"] for r in rows] == ["PLACE"] + ["MODIFY"] * 6 + ["CANCEL"]
    assert [float(r["price"]) for r in rows[1:7]] == [51.0, 52.0, 53.0, 54.0, 55.0, 56.0]


@pytest.mark.asyncio
async def test_invalid_modify_or_cancel_is_rejected_without_using_a_permit(tmp_path):
    path = tmp_path / "actions.csv"
    exchange = SimulatedExchange(path)

    async with OrderExecutor(exchange) as ex:
        with pytest.raises(ValueError):
            await ex.cancel_order("does-not-exist")

        order_id = await ex.place_order("INFY", "BUY", 1, 10.0)
        await ex.cancel_order(order_id)
        with pytest.raises(ValueError):
            await ex.cancel_order(order_id)
        with pytest.raises(ValueError):
            await ex.modify_order(order_id, price=11.0)
        with pytest.raises(ValueError):
            await ex.place_order("INFY", "HOLD", 1, 10.0)
    exchange.close()

    # Only the valid place and cancel reached the exchange.
    assert [r["action"] for r in read_rows(path)] == ["PLACE", "CANCEL"]


@pytest.mark.asyncio
async def test_queue_full_and_shutdown_without_drain(tmp_path):
    exchange = SimulatedExchange(tmp_path / "actions.csv")
    ex = OrderExecutor(exchange, max_queue=2)
    # Not started, so nothing leaves the queue.

    t1 = asyncio.create_task(ex.place_order("INFY", "BUY", 1, 10.0))
    t2 = asyncio.create_task(ex.place_order("INFY", "BUY", 1, 10.0))
    await asyncio.sleep(0)  # let both tasks put their action on the queue

    with pytest.raises(QueueFullError):
        await ex.place_order("INFY", "BUY", 1, 10.0)

    await ex.shutdown(drain=False)

    # Queued producers get an error instead of waiting forever.
    for t in (t1, t2):
        with pytest.raises(ExecutorClosedError):
            await t
    with pytest.raises(ExecutorClosedError):
        await ex.place_order("INFY", "BUY", 1, 10.0)
    exchange.close()


@pytest.mark.asyncio
async def test_shutdown_with_drain_sends_everything_queued(tmp_path):
    path = tmp_path / "actions.csv"
    exchange = SimulatedExchange(path)
    ex = OrderExecutor(exchange, max_actions=5, period=0.1)
    ex.start()

    tasks = [asyncio.create_task(ex.place_order("INFY", "BUY", 1, 10.0)) for _ in range(12)]
    await asyncio.sleep(0)
    await ex.shutdown(drain=True)
    exchange.close()

    assert all(t.done() and t.exception() is None for t in tasks)
    assert len(read_rows(path)) == 12


def test_csv_is_created_with_header(tmp_path):
    path = tmp_path / "actions.csv"
    exchange = SimulatedExchange(path)
    exchange.close()
    with open(path, newline="") as f:
        assert next(csv.reader(f)) == SimulatedExchange.FIELDS


def test_rolling_window_helper():
    assert max_actions_in_rolling_window([0.0, 0.5, 0.99, 1.0, 1.5], 1.0) == 3
    assert max_actions_in_rolling_window([0.0] * 4, 1.0) == 4
