import json
import math
import random
from datetime import datetime

from pipeline.timeutil import to_ms

MIN_DELAY_MS = 5000


def truncated_json(event, rng):
    text = json.dumps(event)
    return text[: rng.randint(60, len(text) - 5)]


def missing_field(event, rng):
    broken = dict(event)
    broken.pop(rng.choice(["event_time", "bus_id", "speed_kmh"]))
    return json.dumps(broken)


def wrong_type(event, rng):
    return json.dumps({**event, "speed_kmh": "fast"})


def bad_timestamp(event, rng):
    return json.dumps({**event, "event_time": "yesterday at noon"})


def out_of_range(event, rng):
    return json.dumps({**event, "speed_kmh": rng.choice([-50.0, 999.0])})


CORRUPTIONS = [truncated_json, missing_field, wrong_type, bad_timestamp, out_of_range]


def build_stream(events, seed, window_ms, lateness_ms, late_rate, expired_share, malformed_rate):
    rng = random.Random(f"faults-{seed}")
    times = [to_ms(datetime.fromisoformat(event["event_time"])) for event in events]
    max_delay = 2 * window_ms + lateness_ms
    cutoff = times[-1] - max_delay
    delayable = [index for index, value in enumerate(times) if value < cutoff]

    late_count = math.ceil(len(events) * late_rate)
    malformed_count = math.ceil(len(events) * malformed_rate)
    if late_count > len(delayable):
        raise ValueError("DURATION_MINUTES is too short for this late rate")

    late = rng.sample(delayable, late_count)
    expired = set(late[: math.ceil(late_count * expired_share)])
    late = set(late)
    remaining = [index for index in range(len(events)) if index not in late]
    malformed = set(rng.sample(remaining, malformed_count))

    stream = []
    for index, event in enumerate(events):
        arrival = times[index]
        payload = json.dumps(event)
        if index in expired:
            arrival += rng.randint(window_ms + lateness_ms + MIN_DELAY_MS, max_delay)
        elif index in late:
            arrival += rng.randint(MIN_DELAY_MS, lateness_ms)
        elif index in malformed:
            payload = rng.choice(CORRUPTIONS)(event, rng)
        stream.append({"arrival_ms": arrival, "key": event["bus_id"], "payload": payload})
    stream.sort(key=lambda record: record["arrival_ms"])
    return stream
