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

class OrderExecutor:
    def __init__(self, exchange, max_actions=10, period=1.0, max_queue=1000):
        self._exchange = exchange
        self._limiter = SlidingWindowRateLimiter(max_actions, period)

        self._queue = asyncio.Queue(maxsize=max_queue)

        self._orders = {}

        self._dispatcher = None
        self._in_flight = set() 
        self._closed = False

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