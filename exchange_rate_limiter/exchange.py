import csv
import time
from pathlib import Path
from datetime import datetime, timezone

class SimulatedExchange:
    FIELDS = ["seq", "action", "order_id", "instrument", "side", "qty", "price",
              "dispatched_at"]

    def __init__(self, csv_path):
        self.csv_path = Path(csv_path)
        self.count = 0
        self._file = open(self.csv_path, "w", newline="")
        self._writer = csv.writer(self._file)
        self._writer.writerow(self.FIELDS)
        self._file.flush()

    async def send(self, action):
        wall = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        self.count += 1
        self._writer.writerow([self.count, action.kind.value, action.order_id, action.instrument,
                               action.side, action.qty, action.price, wall])
        self._file.flush()

    def close(self):
        self._file.close()