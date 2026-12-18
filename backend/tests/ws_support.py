"""What the stream and search WebSocket tests share."""

import threading
import time
from collections.abc import Callable
from typing import Any

from tests.fakes import Fakes, LiveConsumers

DEV = {"name": "dev", "env": "dev", "bootstrap_servers": "b1:9092"}

# Each deletes, disconnects or edits the `dev` cluster: a running stream/search must end `closed`.
CLUSTER_CHANGES: list[Callable[[Any], Any]] = [
    lambda c: c.delete("/api/clusters/dev"),
    lambda c: c.post("/api/clusters/dev/disconnect"),
    lambda c: c.put("/api/clusters/dev", json={**DEV, "region": "eu"}),
]
CLUSTER_CHANGE_IDS = ["delete", "disconnect", "edit"]


def two_partition_consumers() -> LiveConsumers:
    return LiveConsumers(marks={0: (0, 5), 1: (0, 5)})


def fakes_for(consumers: LiveConsumers) -> Fakes:
    fakes = Fakes()
    fakes.marks = consumers.marks or fakes.marks
    return fakes


def worker_threads(prefix: str) -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name.startswith(prefix)]


def within(seconds: float, condition: Callable[[], bool]) -> bool:
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() > deadline:
            return False
        time.sleep(0.01)
    return True
