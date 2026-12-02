"""
Local WebSocket publisher for an exchange market data feed.
"""

import argparse
import asyncio
import json
import logging
import random
from datetime import datetime, timedelta, timezone

from websockets.asyncio.server import broadcast, serve

log = logging.getLogger("publisher")

START_PRICES = {"INFY": 1500.0, "TCS": 3500.0, "RELIANCE": 2500.0, "HDFCBANK": 1600.0}
TICK_SIZE = 0.05 


def to_iso_z(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


class TickGenerator:
    def __init__(self, speed=1.0, seed=None, start=None):
        self.speed = speed
        self.rng = random.Random(seed)
        self.prices = dict(START_PRICES)
        self.exchange_time = start or datetime.now(timezone.utc)

    def next_tick(self, real_seconds):
        self.exchange_time += timedelta(seconds=real_seconds * self.speed)
        instrument = self.rng.choice(list(self.prices))

        price = self.prices[instrument] * (1 + self.rng.gauss(0, 0.0005))
        price = round(round(price / TICK_SIZE) * TICK_SIZE, 2)
        self.prices[instrument] = price

        return {
            "instrument": instrument,
            "timestamp": to_iso_z(self.exchange_time),
            "ltp": price,
            "ltq": self.rng.randint(1, 100),
        }


class TickPublisher:
    def __init__(self, host="127.0.0.1", port=8765, ticks_per_sec=20, speed=1.0,
                 fault_rate=0.02, seed=None):
        self.host = host
        self.port = port
        self.interval = 1 / ticks_per_sec
        self.fault_rate = fault_rate
        self.generator = TickGenerator(speed=speed, seed=seed)
        self.rng = random.Random(seed)
        self._server = None
        self._task = None

    async def start(self):
        self._server = await serve(self._handler, self.host, self.port)
        self.port = self._server.sockets[0].getsockname()[1]
        self._task = asyncio.create_task(self._publish_loop())
        log.info("publishing on ws://%s:%d", self.host, self.port)

    async def stop(self):
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        if self._server:
            self._server.close()
            await self._server.wait_closed()

    async def _handler(self, websocket):
        log.info("client connected: %s", websocket.remote_address)
        await websocket.wait_closed()
        log.info("client disconnected: %s", websocket.remote_address)

    async def _publish_loop(self):
        held_back = None
        while True:
            await asyncio.sleep(self.interval)
            message = json.dumps(self.generator.next_tick(self.interval))

            roll = self.rng.random()
            if roll < self.fault_rate:
                batch = [message, message]
            elif roll < 2 * self.fault_rate and held_back is None:
                held_back = message
                continue
            elif roll < 3 * self.fault_rate:
                batch = ['{"instrument": "INFY", "ltp": "bad"}', message]
            else:
                batch = [message]

            if held_back is not None:
                batch.append(held_back)
                held_back = None

            for m in batch:
                broadcast(self._server.connections, m)


async def main():
    parser = argparse.ArgumentParser(description="Local WebSocket tick publisher")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--rate", type=float, default=20, help="ticks per real second")
    parser.add_argument("--speed", type=float, default=1.0,
                        help="exchange-time speed-up, e.g. 30 = one candle every 2s")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()

    publisher = TickPublisher(args.host, args.port, args.rate, args.speed, seed=args.seed)
    await publisher.start()
    try:
        await asyncio.Event().wait()
    finally:
        await publisher.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
