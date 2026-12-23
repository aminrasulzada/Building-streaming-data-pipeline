import pytest

from pipeline.config import window_rule
from pipeline.faults import build_stream
from pipeline.simulator import generate_events
from pipeline.validation import InvalidEvent, validate
from pipeline.windowing import WindowAggregator


def make_stream(seed, rule):
    window, lateness = rule
    events = generate_events(seed, 5, 30)
    return build_stream(events, seed, window * 1000, lateness * 1000, 0.08, 0.3, 0.02)


@pytest.mark.parametrize(
    "student_id, rule", [(3, (30, 10)), (5, (120, 60)), ("M2026200685", (60, 30))]
)
def test_window_rule(student_id, rule):
    assert window_rule(student_id) == rule


def test_same_seed_gives_same_stream():
    assert make_stream(1, (30, 10)) == make_stream(1, (30, 10))
    assert make_stream(1, (30, 10)) != make_stream(2, (30, 10))


@pytest.mark.parametrize("rule", [(30, 10), (60, 30), (120, 60)])
def test_fault_shares(rule):
    stream = make_stream(42, rule)
    aggregator = WindowAggregator(rule[0] * 1000, rule[1] * 1000)
    malformed = out_of_order = expired = 0
    for record in stream:
        try:
            event = validate(record["payload"])
        except InvalidEvent:
            malformed += 1
            continue
        assert event.bus_id == record["key"]
        newest = aggregator.max_event_ms.get(event.bus_id, 0)
        out_of_order += event.event_ms < newest
        expired += not aggregator.add(event.bus_id, event.event_ms, event.speed)
    assert malformed / len(stream) >= 0.01
    assert out_of_order / len(stream) >= 0.05
    assert 0 < expired < out_of_order


def test_event_ids_are_unique():
    events = generate_events(42, 5, 30)
    assert len({event["event_id"] for event in events}) == len(events)
