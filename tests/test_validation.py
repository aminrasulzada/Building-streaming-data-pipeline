import json
from datetime import UTC, datetime, timedelta

import pytest

from pipeline.validation import InvalidEvent, validate

GOOD = {
    "event_id": "7d9f4c1e-3a55-4b0e-9a63-0d1d6c1f2b11",
    "event_time": "2026-12-01T08:00:01.500+00:00",
    "bus_id": "BUS-001",
    "speed_kmh": 31.5,
}


def test_valid_event():
    event = validate(json.dumps(GOOD).encode())
    assert (event.bus_id, event.speed) == ("BUS-001", 31.5)
    assert event.event_ms % 60_000 == 1_500


def test_timezone_is_converted():
    local = {**GOOD, "event_time": "2026-12-01T12:00:01.500+04:00"}
    assert validate(json.dumps(local)).event_ms == validate(json.dumps(GOOD)).event_ms


@pytest.mark.parametrize(
    "raw",
    [None, b"", b"\xff\xfe", b"\x00", b"{", b"[]", b"5", b"[" * 100_000, b"1" * 5_000],
)
def test_broken_payloads(raw):
    with pytest.raises(InvalidEvent):
        validate(raw)


@pytest.mark.parametrize("field", list(GOOD))
def test_missing_or_null_field(field):
    without = {key: value for key, value in GOOD.items() if key != field}
    for data in (without, {**GOOD, field: None}):
        with pytest.raises(InvalidEvent, match=field):
            validate(json.dumps(data))


@pytest.mark.parametrize(
    "change",
    [
        {"speed_kmh": "fast"},
        {"speed_kmh": True},
        {"speed_kmh": -1},
        {"speed_kmh": 121},
        {"speed_kmh": 10**400},
        {"speed_kmh": float("nan")},
        {"event_time": "yesterday"},
        {"event_time": 5},
        {"event_time": "2026-12-01T08:00:00"},
        {"event_time": "0001-01-01T00:00:00+05:00"},
        {"event_id": "abc"},
        {"event_id": 7},
        {"bus_id": "BUS-1"},
        {"bus_id": "BUS-001\n"},
        {"bus_id": ["BUS-001"]},
    ],
)
def test_bad_values(change):
    with pytest.raises(InvalidEvent):
        validate(json.dumps({**GOOD, **change}))


def test_future_event_is_rejected():
    future = (datetime.now(UTC) + timedelta(days=1)).isoformat()
    with pytest.raises(InvalidEvent, match="future"):
        validate(json.dumps({**GOOD, "event_time": future}))
