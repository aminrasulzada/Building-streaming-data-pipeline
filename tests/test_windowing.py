from pipeline.windowing import WindowAggregator

WINDOW = 30_000
LATENESS = 10_000


def make():
    return WindowAggregator(WINDOW, LATENESS)


def test_count_and_average():
    aggregator = make()
    aggregator.add("a", 1_000, 10)
    aggregator.add("a", 2_000, 20)
    window = aggregator.take_changes()[("a", 0)]
    assert (window.count, window.average) == (2, 15)


def test_boundary_event_goes_to_next_window():
    aggregator = make()
    aggregator.add("a", 29_999, 1)
    aggregator.add("a", 30_000, 1)
    assert set(aggregator.take_changes()) == {("a", 0), ("a", 30_000)}


def test_late_event_inside_allowance_updates_old_window():
    aggregator = make()
    aggregator.add("a", 29_000, 10)
    aggregator.add("a", 39_999, 10)
    assert aggregator.add("a", 5_000, 40)
    window = aggregator.take_changes()[("a", 0)]
    assert (window.count, window.average, window.closed) == (2, 25, False)


def test_window_closes_exactly_at_watermark():
    aggregator = make()
    aggregator.add("a", 29_000, 10)
    aggregator.add("a", 40_000, 10)
    assert not aggregator.add("a", 5_000, 40)
    window = aggregator.take_changes()[("a", 0)]
    assert (window.count, window.closed) == (1, True)


def test_old_event_never_moves_watermark_back():
    aggregator = make()
    aggregator.add("a", 45_000, 1)
    aggregator.add("a", 31_000, 1)
    assert aggregator.watermark("a") == 35_000


def test_entities_have_separate_watermarks():
    aggregator = make()
    aggregator.add("a", 500_000, 1)
    assert aggregator.add("b", 1_000, 1)


def test_restored_state_continues_the_same():
    events = [("a", 1_000, 3), ("a", 35_000, 4), ("a", 9_000, 5), ("a", 41_000, 6), ("a", 2_000, 7)]
    full = make()
    expected = [full.add(*event) for event in events]

    first = make()
    actual = [first.add(*event) for event in events[:3]]
    second = make()
    second.restore("a", first.max_event_ms["a"], list(first.open_windows["a"].values()))
    actual += [second.add(*event) for event in events[3:]]

    assert actual == expected == [True, True, True, True, False]
    assert second.open_windows == full.open_windows
