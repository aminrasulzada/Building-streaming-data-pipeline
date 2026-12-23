import copy
import json
import uuid
from types import SimpleNamespace

import pytest

from pipeline.consumer import StreamConsumer
from pipeline.windowing import Window

SETTINGS = SimpleNamespace(window_ms=30_000, lateness_ms=10_000, reprocess=False)


class FakeMessage:
    def __init__(self, offset, value):
        self._offset = offset
        self._value = value

    def topic(self):
        return "buses"

    def partition(self):
        return 0

    def offset(self):
        return self._offset

    def key(self):
        return b"BUS-001"

    def value(self):
        return self._value


class FakeKafka:
    def __init__(self):
        self.commits = []
        self.broken = False

    def commit(self, offsets, asynchronous):
        if self.broken:
            raise RuntimeError("killed before commit")
        self.commits.append(offsets[0].offset)

    def assign(self, partitions):
        self.assigned = partitions


class FakeStore:
    def __init__(self):
        self.ids = set()
        self.windows = {}
        self.late = {}
        self.dead = {}
        self.buses = {}
        self.offsets = {}

    def known_ids(self, ids):
        return self.ids & ids

    def save(self, batch):
        self.ids |= batch.event_ids
        self.windows.update(copy.deepcopy(batch.windows))
        self.late.update({item[0].event_id: item for item in batch.late})
        self.dead.update({row[:3]: row for row in batch.dead})
        self.buses.update(batch.buses)
        self.offsets.update(batch.offsets)

    def next_offset(self, topic, partition):
        return self.offsets.get((topic, partition))

    def load_buses(self, topic, partition):
        return {
            bus_id: (
                state[2],
                [
                    Window(w.start_ms, w.end_ms, w.count, w.total)
                    for (owner, _), w in self.windows.items()
                    if owner == bus_id and not w.closed
                ],
            )
            for bus_id, state in self.buses.items()
        }


def message(offset, second, speed=30.0):
    data = {
        "event_id": str(uuid.UUID(int=offset)),
        "event_time": f"2026-12-01T08:{second // 60:02d}:{second % 60:02d}+00:00",
        "bus_id": "BUS-001",
        "speed_kmh": speed,
    }
    return FakeMessage(offset, json.dumps(data).encode())


def start(store, kafka=None):
    consumer = StreamConsumer(SETTINGS, kafka or FakeKafka(), store)
    partition = SimpleNamespace(topic="buses", partition=0, offset=None)
    consumer.on_assign(consumer.kafka, [partition])
    return consumer, partition


SECONDS = [1, 5, 31, 12, 44, 3, 75, 50, 66, 20]


def test_malformed_burst_does_not_stop_or_change_results():
    clean = FakeStore()
    start(clean)[0].handle([message(1, 1), message(2, 5)])
    dirty = FakeStore()
    burst = [FakeMessage(offset, b"\x00\xff{") for offset in range(100, 600)]
    start(dirty)[0].handle([message(1, 1), *burst, message(2, 5)])
    assert dirty.windows == clean.windows
    assert len(dirty.dead) == 500
    assert all("\x00" not in row[4] and row[5] for row in dirty.dead.values())


@pytest.mark.parametrize("crash_at", range(1, len(SECONDS)))
def test_crash_between_database_write_and_commit(crash_at):
    messages = [message(offset, second) for offset, second in enumerate(SECONDS)]
    expected = FakeStore()
    start(expected)[0].handle(messages)

    store = FakeStore()
    kafka = FakeKafka()
    kafka.broken = True
    with pytest.raises(RuntimeError):
        start(store, kafka)[0].handle(messages[:crash_at])
    assert kafka.commits == []

    consumer, partition = start(store)
    assert partition.offset == crash_at
    consumer.handle(messages[partition.offset :])
    assert store.windows == expected.windows
    assert store.late == expected.late


def test_same_events_twice_change_nothing():
    messages = [message(offset, second) for offset, second in enumerate(SECONDS)]
    store = FakeStore()
    consumer, _ = start(store)
    consumer.handle(messages)
    before = copy.deepcopy((store.windows, store.late))
    consumer.handle(messages)
    assert (store.windows, store.late) == before
    assert consumer.totals["duplicates"] == len(messages)
