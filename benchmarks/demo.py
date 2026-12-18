"""Live rank-local observations, independent of the benchmark result stream."""

import sys
from time import monotonic


class Demo:
    COLORS = {"PROPOSE": 34, "RETRY": 33, "DECIDED": 32, "FAILED": 31, "TIMEOUT": 31}

    def __init__(self, rank, start, trace=False, color=False):
        self.rank = rank
        self.start = start
        self.trace = trace
        self.color = color

    def event(self, name, details):
        elapsed = (monotonic() - self.start) * 1000
        if self.color and name in self.COLORS:
            name = f"\033[1;{self.COLORS[name]}m{name}\033[0m"
        print(
            f"[{elapsed:9.3f} ms] rank {self.rank}  {name}  {details}",
            file=sys.stderr,
            flush=True,
        )

    def message(self, target, payload):
        if self.trace:
            fields = " ".join(f"{k}={v}" for k, v in payload.items() if k != "type")
            self.event(payload["type"], f"-> {target}  {fields}")
