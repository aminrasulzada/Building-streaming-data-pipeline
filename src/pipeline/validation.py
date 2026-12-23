import json
import re
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from pipeline.timeutil import to_ms

BUS_ID = re.compile(r"BUS-\d{3}", re.ASCII)
MIN_SPEED = 0
MAX_SPEED = 120
MIN_YEAR = 2020
MAX_CLOCK_SKEW = timedelta(minutes=5)
REQUIRED = ("event_id", "event_time", "bus_id", "speed_kmh")


class InvalidEvent(Exception):
    pass


@dataclass(frozen=True)
class Event:
    event_id: str
    event_ms: int
    bus_id: str
    speed: float


def parse_event_id(value):
    try:
        return str(uuid.UUID(value))
    except (ValueError, TypeError, AttributeError):
        raise InvalidEvent("event_id is not a UUID") from None


def parse_time(value):
    try:
        parsed = datetime.fromisoformat(value)
    except (ValueError, TypeError):
        raise InvalidEvent("event_time is not an ISO 8601 timestamp") from None
    if parsed.tzinfo is None:
        raise InvalidEvent("event_time has no timezone")
    if parsed.year < MIN_YEAR:
        raise InvalidEvent("event_time is too old")
    if parsed > datetime.now(UTC) + MAX_CLOCK_SKEW:
        raise InvalidEvent("event_time is in the future")
    return to_ms(parsed)


def parse_speed(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise InvalidEvent("speed_kmh is not a number")
    if not MIN_SPEED <= value <= MAX_SPEED:
        raise InvalidEvent("speed_kmh is out of range")
    return float(value)


def validate(raw):
    if raw is None:
        raise InvalidEvent("empty message")
    try:
        data = json.loads(raw)
    except (ValueError, RecursionError):
        raise InvalidEvent("not valid JSON") from None
    if not isinstance(data, dict):
        raise InvalidEvent("not a JSON object")
    for field in REQUIRED:
        if data.get(field) is None:
            raise InvalidEvent(f"missing field: {field}")
    if not isinstance(data["bus_id"], str) or not BUS_ID.fullmatch(data["bus_id"]):
        raise InvalidEvent("bus_id has the wrong format")
    return Event(
        event_id=parse_event_id(data["event_id"]),
        event_ms=parse_time(data["event_time"]),
        bus_id=data["bus_id"],
        speed=parse_speed(data["speed_kmh"]),
    )
