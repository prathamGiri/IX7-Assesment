"""
Tests for the live market data module.
"""

import asyncio
import csv
import json
from datetime import datetime, timedelta, timezone

import pytest
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve

from candle_aggregator import CandleAggregator, CsvCandleWriter
from market_data import (
    Distributor,
    MarketDataService,
    Tick,
    parse_tick,
)
from publisher import TickPublisher


def ts(text):
    return datetime.fromisoformat(text).astimezone(timezone.utc)


def tick(instrument, time_text, ltp, ltq=1):
    return Tick(instrument, ts(f"2026-11-17T{time_text}Z"), ltp, ltq)


def msg(instrument, time_text, ltp, ltq=1):
    return json.dumps({"instrument": instrument, "timestamp": f"2026-11-17T{time_text}Z",
                       "ltp": ltp, "ltq": ltq})


def read_csv(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))



def test_parse_example_tick_from_brief():
    t = parse_tick('{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00.125Z", '
                   '"ltp": 25999.50, "ltq": 25}')
    assert t.instrument == "INFY"
    assert t.timestamp == datetime(2026, 11, 17, 9, 15, 0, 125000, tzinfo=timezone.utc)
    assert t.ltp == 25999.5
    assert t.ltq == 25


@pytest.mark.parametrize("raw", [
    "not json",
    "[1, 2]",
    '{"timestamp": "2026-11-17T09:15:00Z", "ltp": 1, "ltq": 1}',                   
    '{"instrument": "INFY", "timestamp": "yesterday", "ltp": 1, "ltq": 1}',
    '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00", "ltp": 1, "ltq": 1}',  
    '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00Z", "ltp": -5, "ltq": 1}',
    '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00Z", "ltp": "10", "ltq": 1}',
    '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00Z", "ltp": 10, "ltq": 0}',
    '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00Z", "ltp": 10, "ltq": true}',
    '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00Z", "ltp": 10, "ltq": 2.5}',
])
def test_parse_rejects_invalid_messages(raw):
    with pytest.raises(ValueError):
        parse_tick(raw)



def test_ohlcv_values():
    agg = CandleAggregator()
    for t in [tick("INFY", "09:15:01.000", 100, 5), tick("INFY", "09:15:20.000", 105, 3),
              tick("INFY", "09:15:40.000", 98, 2), tick("INFY", "09:15:59.000", 101, 10)]:
        agg.add_tick(t)
    [c] = agg.flush()
    assert (c.open, c.high, c.low, c.close, c.volume, c.trades) == (100, 105, 98, 101, 20, 4)
    assert c.start == ts("2026-11-17T09:15:00Z")
    assert c.end == ts("2026-11-17T09:16:00Z")


def test_interval_boundary():
    agg = CandleAggregator()
    agg.add_tick(tick("INFY", "09:15:59.999", 100))
    agg.add_tick(tick("INFY", "09:16:00.000", 200))
    candles = agg.flush()
    assert [(c.start.minute, c.close) for c in candles] == [(15, 100), (16, 200)]


def test_candle_closes_only_after_watermark_passes_end_plus_grace():
    agg = CandleAggregator(grace=timedelta(seconds=2))
    agg.add_tick(tick("INFY", "09:15:30.000", 100))

    _, closed = agg.add_tick(tick("INFY", "09:16:01.000", 101))
    assert closed == []                      

    _, closed = agg.add_tick(tick("INFY", "09:16:02.000", 102))
    assert [c.start.minute for c in closed] == [15]
    assert closed[0].complete is True


def test_out_of_order_tick_inside_grace_still_counts():
    agg = CandleAggregator(grace=timedelta(seconds=2))
    agg.add_tick(tick("INFY", "09:15:10.000", 100))
    agg.add_tick(tick("INFY", "09:16:00.500", 300))      
    status, _ = agg.add_tick(tick("INFY", "09:15:59.000", 110))  
    assert status == "ok"
    _, closed = agg.add_tick(tick("INFY", "09:16:05.000", 301))
    assert closed[0].close == 110


def test_out_of_order_inside_minute_sets_open_and_close_by_exchange_time():
    agg = CandleAggregator()
    agg.add_tick(tick("INFY", "09:15:30.000", 100))
    agg.add_tick(tick("INFY", "09:15:10.000", 90))  
    agg.add_tick(tick("INFY", "09:15:50.000", 120))
    agg.add_tick(tick("INFY", "09:15:40.000", 110))  
    [c] = agg.flush()
    assert c.open == 90
    assert c.close == 120


def test_duplicate_tick_is_ignored():
    agg = CandleAggregator()
    agg.add_tick(tick("INFY", "09:15:10.000", 100, 5))
    status, _ = agg.add_tick(tick("INFY", "09:15:10.000", 100, 5))
    assert status == "duplicate"
    [c] = agg.flush()
    assert c.volume == 5 and c.trades == 1
    assert agg.duplicates == 1


def test_late_tick_is_dropped():
    agg = CandleAggregator(grace=timedelta(seconds=2))
    agg.add_tick(tick("INFY", "09:15:10.000", 100))
    agg.add_tick(tick("INFY", "09:16:05.000", 101))       
    status, _ = agg.add_tick(tick("INFY", "09:15:30.000", 999))
    assert status == "late"
    assert agg.late == 1


def test_instruments_are_independent_and_quiet_ones_still_close():
    agg = CandleAggregator()
    agg.add_tick(tick("INFY", "09:15:10.000", 100))
    agg.add_tick(tick("TCS", "09:15:20.000", 3000))
    
    _, closed = agg.add_tick(tick("TCS", "09:16:10.000", 3010))
    assert sorted((c.instrument, c.close) for c in closed) == [("INFY", 100), ("TCS", 3000)]


def test_flush_marks_open_candles_incomplete():
    agg = CandleAggregator()
    agg.add_tick(tick("INFY", "09:15:10.000", 100))
    [c] = agg.flush()
    assert c.complete is False
    assert agg.flush() == []



@pytest.mark.asyncio
async def test_csv_header_written_once_and_rows_appended(tmp_path):
    path = tmp_path / "candles.csv"
    agg = CandleAggregator()
    agg.add_tick(tick("INFY", "09:15:10.000", 100, 5))
    [candle] = agg.flush()

    for _ in range(2):
        writer = CsvCandleWriter(path)
        await writer.start()
        writer.write(candle)
        await writer.close()

    with open(path, newline="") as f:
        lines = list(csv.reader(f))
    assert lines[0] == CsvCandleWriter.FIELDS
    assert len(lines) == 3
    assert lines[1][0] == "INFY" and lines[1][-1] == "False"


@pytest.mark.asyncio
async def test_csv_refuses_file_with_different_header(tmp_path):
    path = tmp_path / "candles.csv"
    path.write_text("something,else\n")
    with pytest.raises(ValueError):
        await CsvCandleWriter(path).start()



@pytest.mark.asyncio
async def test_ticks_only_go_to_interested_subscribers():
    d = Distributor()
    infy = d.subscribe("a", ["INFY"])
    both = d.subscribe("b", ["INFY", "TCS"])
    t1, t2 = tick("INFY", "09:15:00.000", 1), tick("TCS", "09:15:00.000", 2)
    d.publish(t1)
    d.publish(t2)
    assert infy.queue.qsize() == 1
    assert both.queue.qsize() == 2
    # Same object for both subscribers, no copying.
    assert infy.queue.get_nowait() is both.queue.get_nowait()

    d.unsubscribe(both)
    d.publish(t1)
    assert both.queue.qsize() == 1


@pytest.mark.asyncio
async def test_slow_subscriber_drops_oldest_and_does_not_affect_others():
    d = Distributor()
    slow = d.subscribe("slow", ["INFY"], maxsize=3)
    fast = d.subscribe("fast", ["INFY"], maxsize=100)
    ticks = [tick("INFY", f"09:15:{i:02d}.000", 100 + i) for i in range(10)]
    for t in ticks:
        d.publish(t)

    assert slow.dropped == 7
    assert [slow.queue.get_nowait().ltp for _ in range(3)] == [107, 108, 109] 
    assert fast.queue.qsize() == 10 and fast.dropped == 0


async def wait_for(condition, timeout=5.0):
    async with asyncio.timeout(timeout):
        while not condition():
            await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_end_to_end_over_websocket(tmp_path):
    script = [
        msg("INFY", "09:15:01.000", 100, 5),
        "garbage",                                  
        msg("INFY", "09:15:30.000", 110, 5),
        msg("INFY", "09:15:30.000", 110, 5),       
        msg("TCS", "09:15:45.000", 3000, 1),
        msg("INFY", "09:16:05.000", 105, 1),    
    ]

    async def handler(ws):
        for m in script:
            await ws.send(m)
        await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        path = tmp_path / "candles.csv"
        service = MarketDataService(f"ws://127.0.0.1:{port}", path)
        sub = service.distributor.subscribe("s", ["INFY"])
        await service.start()
        await wait_for(lambda: service.feed.received == len(script))
        await service.stop()

    rows = read_csv(path)
    assert [(r["instrument"], r["start"][11:16], r["complete"]) for r in rows] == [
        ("INFY", "09:15", "True"), ("TCS", "09:15", "True"), ("INFY", "09:16", "False")]
    infy = rows[0]
    assert (float(infy["open"]), float(infy["close"]), int(infy["volume"])) == (100, 110, 10)
    assert service.feed.invalid == 1
    assert service.aggregator.duplicates == 1
    assert sub.queue.qsize() == 3    


@pytest.mark.asyncio
async def test_reconnects_after_server_drops_connection(tmp_path):
    connections = 0

    async def handler(ws):
        nonlocal connections
        connections += 1
        if connections == 1:
            await ws.send(msg("INFY", "09:15:01.000", 100))
            await ws.close()                         
        else:
            await ws.send(msg("INFY", "09:15:02.000", 101))
            await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        service = MarketDataService(f"ws://127.0.0.1:{port}", tmp_path / "c.csv",
                                    initial_backoff=0.05)
        await service.start()
        await wait_for(lambda: service.feed.received == 2)
        await service.stop()

    assert service.feed.connects == 2
    [row] = read_csv(tmp_path / "c.csv")
    assert row["trades"] == "2"


@pytest.mark.asyncio
async def test_publisher_sends_valid_ticks():
    publisher = TickPublisher(port=0, ticks_per_sec=200, speed=30, seed=1)
    await publisher.start()
    try:
        async with connect(f"ws://127.0.0.1:{publisher.port}", proxy=None) as ws:
            messages = [await ws.recv() for _ in range(50)]
    finally:
        await publisher.stop()

    valid = 0
    for m in messages:
        try:
            parse_tick(m)
            valid += 1
        except ValueError:
            pass
    assert valid >= 40
