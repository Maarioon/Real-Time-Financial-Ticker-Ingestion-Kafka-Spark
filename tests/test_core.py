from ticker.windows import WindowAggregator


def test_average_per_symbol_window():
    w = WindowAggregator()
    for ts, p in [(0, 10), (30, 20), (70, 100)]:
        w.add("BTC", ts, p)
    assert w.acc[("BTC", 0)] == [10, 20] and w.acc[("BTC", 60)] == [100]


def test_late_event_within_watermark_is_included():
    w = WindowAggregator(lateness_s=600)
    w.add("BTC", 1000, 5)
    assert w.add("BTC", 700, 7)                # 5 minutes late, inside the 10 minute watermark
    assert w.acc[("BTC", 660)] == [7]


def test_event_beyond_watermark_dropped_and_windows_close():
    w = WindowAggregator(lateness_s=600)
    w.add("BTC", 0, 1)
    w.add("BTC", 2000, 2)
    assert not w.add("BTC", 100, 9) and w.dropped == 1
    closed = w.closed()
    assert closed == [{"symbol": "BTC", "window_start": 0, "avg": 1.0, "n": 1}]
