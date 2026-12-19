"""Tumbling window averages with a watermark (max event time seen minus allowed lateness)."""
from __future__ import annotations


class WindowAggregator:
    def __init__(self, window_s: int = 60, lateness_s: int = 600):
        self.window, self.lateness = window_s, lateness_s
        self.max_ts = 0
        self.acc: dict[tuple[str, int], list[float]] = {}
        self.dropped = 0

    @property
    def watermark(self) -> int:
        return self.max_ts - self.lateness

    def add(self, symbol: str, ts: int, price: float) -> bool:
        if ts < self.watermark:
            self.dropped += 1
            return False
        self.max_ts = max(self.max_ts, ts)
        self.acc.setdefault((symbol, ts // self.window * self.window), []).append(price)
        return True

    def closed(self) -> list[dict]:
        """Windows entirely behind the watermark are final and can be emitted."""
        out = []
        for (sym, start), prices in sorted(self.acc.items(), key=lambda kv: kv[0][1]):
            if start + self.window <= self.watermark:
                out.append({"symbol": sym, "window_start": start, "avg": sum(prices) / len(prices), "n": len(prices)})
        return out
