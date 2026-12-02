"""
Trade order executor
"""

import asyncio
import csv
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path

from rlim import SlidingWindowRateLimiter
from exchange import SimulatedExchange

class ActionType(Enum):
    PLACE = "PLACE"
    MODIFY = "MODIFY"
    CANCEL = "CANCEL"


@dataclass(frozen=True)
class Action:
    kind: ActionType
    order_id: str
    instrument: str
    side: str
    qty: int
    price: float

class QueueFullError(Exception):
    """Too many actions waiting. The producer should slow down."""

class ExecutorClosedError(Exception):
    """The executor is shut down, or was shut down before this action was sent."""

class OrderExecutor:
    def __init__(self, exchange, max_actions=10, period=1.0, max_queue=1000):
        self._exchange = exchange
        self._limiter = SlidingWindowRateLimiter(max_actions, period)

        self._queue = asyncio.Queue(maxsize=max_queue)

        self._orders = {}

        self._dispatcher = None
        self._in_flight = set() 
        self._closed = False
        
    async def __aenter__(self):
        self.start()
        return self

    async def __aexit__(self, *exc):
        await self.shutdown(drain=True)

    def start(self):
        self._dispatcher = asyncio.create_task(self._dispatch_loop(), name="order-dispatcher")

    async def place_order(self, instrument, side, qty, price):
        if side not in ("BUY", "SELL"):
            raise ValueError("side must be BUY or SELL")
        if qty <= 0 or price <= 0:
            raise ValueError("qty and price must be positive")
        order_id = uuid.uuid4().hex[:12]
        action = Action(ActionType.PLACE, order_id, instrument, side, qty, price)
        future = self._submit(action)
        self._orders[order_id] = {"instrument": instrument, "side": side,
                                  "qty": qty, "price": price, "cancelled": False}
        await asyncio.shield(future)
        return order_id

    async def modify_order(self, order_id, qty=None, price=None):
        order = self._get_open_order(order_id)
        new_qty = order["qty"] if qty is None else qty
        new_price = order["price"] if price is None else price
        if new_qty <= 0 or new_price <= 0:
            raise ValueError("qty and price must be positive")
        action = Action(ActionType.MODIFY, order_id, order["instrument"], order["side"],
                        new_qty, new_price)
        future = self._submit(action)
        order["qty"], order["price"] = new_qty, new_price
        await asyncio.shield(future)

    async def cancel_order(self, order_id):
        order = self._get_open_order(order_id)
        action = Action(ActionType.CANCEL, order_id, order["instrument"], order["side"],
                        order["qty"], order["price"])
        future = self._submit(action)
        order["cancelled"] = True
        await asyncio.shield(future)

    def _submit(self, action):
        if self._closed:
            raise ExecutorClosedError("executor is shut down")
        future = asyncio.get_running_loop().create_future()
        try:
            self._queue.put_nowait((action, future))
        except asyncio.QueueFull:
            raise QueueFullError(f"{self._queue.maxsize} actions already waiting") from None
        return future

    def _get_open_order(self, order_id):
        order = self._orders.get(order_id)
        if order is None:
            raise ValueError(f"unknown order {order_id}")
        if order["cancelled"]:
            raise ValueError(f"order {order_id} is already cancelled")
        return order

    async def _dispatch_loop(self):
        while True:
            action, future = await self._queue.get()
            try:
                await self._limiter.acquire()
                task = asyncio.create_task(self._send(action, future))
                self._in_flight.add(task)
                task.add_done_callback(self._in_flight.discard)
            except asyncio.CancelledError:
                if not future.done():
                    future.set_exception(ExecutorClosedError("shut down before dispatch"))
                raise
            finally:
                self._queue.task_done()

    async def _send(self, action, future):
        try:
            await self._exchange.send(action)
            if not future.done():
                future.set_result(None)
        except Exception as e:
            if not future.done():
                future.set_exception(e)
        
    async def shutdown(self, drain=True):
        """Stop accepting actions. drain=True sends everything already queued first."""
        self._closed = True
        if drain:
            await self._queue.join()

        if self._dispatcher:
            self._dispatcher.cancel()
            await asyncio.gather(self._dispatcher, return_exceptions=True)
        if self._in_flight:
            await asyncio.gather(*self._in_flight, return_exceptions=True)

        while not self._queue.empty():
            _, future = self._queue.get_nowait()
            self._queue.task_done()
            if not future.done():
                future.set_exception(ExecutorClosedError("shut down before dispatch"))