import random
import uuid
from datetime import UTC, datetime

from pipeline.timeutil import from_ms, to_ms

START_MS = to_ms(datetime(2026, 12, 1, 8, 0, tzinfo=UTC))
ROUTES = ["3", "5", "14", "65", "88"]
MAX_SPEED = 90.0


def generate_events(seed, buses, duration_minutes):
    rng = random.Random(seed)
    end_ms = START_MS + duration_minutes * 60_000
    events = []
    for number in range(1, buses + 1):
        bus_id = f"BUS-{number:03d}"
        route = rng.choice(ROUTES)
        speed = rng.uniform(15, 45)
        now = START_MS + rng.randint(0, 2000)
        while now < end_ms:
            speed = min(MAX_SPEED, max(0.0, speed + rng.gauss(0, 4)))
            events.append(
                {
                    "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
                    "event_time": from_ms(now).isoformat(timespec="milliseconds"),
                    "bus_id": bus_id,
                    "route": route,
                    "speed_kmh": round(speed, 2),
                }
            )
            now += rng.randint(1500, 2500)
    events.sort(key=lambda event: (event["event_time"], event["bus_id"]))
    return events
