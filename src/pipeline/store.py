from dataclasses import dataclass, field

import psycopg

from pipeline.timeutil import from_ms, to_ms
from pipeline.windowing import Window

UPSERT_WINDOW = """
INSERT INTO window_results
    (window_start, window_end, bus_id, event_count, speed_sum, avg_speed, is_closed)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (window_start, bus_id) DO UPDATE SET
    event_count = EXCLUDED.event_count,
    speed_sum = EXCLUDED.speed_sum,
    avg_speed = EXCLUDED.avg_speed,
    is_closed = EXCLUDED.is_closed
"""

INSERT_LATE = """
INSERT INTO late_events
    (event_id, bus_id, event_time, speed_kmh, window_start, watermark)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
"""

INSERT_DEAD = """
INSERT INTO dead_letters
    (topic, kafka_partition, kafka_offset, message_key, payload, reason)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (topic, kafka_partition, kafka_offset) DO NOTHING
"""

UPSERT_BUS = """
INSERT INTO bus_state (bus_id, topic, kafka_partition, max_event_time)
VALUES (%s, %s, %s, %s)
ON CONFLICT (bus_id) DO UPDATE SET
    topic = EXCLUDED.topic,
    kafka_partition = EXCLUDED.kafka_partition,
    max_event_time = EXCLUDED.max_event_time
"""

UPSERT_OFFSET = """
INSERT INTO partition_offsets (topic, kafka_partition, next_offset)
VALUES (%s, %s, %s)
ON CONFLICT (topic, kafka_partition) DO UPDATE SET
    next_offset = EXCLUDED.next_offset
"""


@dataclass
class Batch:
    event_ids: set = field(default_factory=set)
    windows: dict = field(default_factory=dict)
    late: list = field(default_factory=list)
    dead: list = field(default_factory=list)
    buses: dict = field(default_factory=dict)
    offsets: dict = field(default_factory=dict)


class Store:
    def __init__(self, db):
        self.conn = psycopg.connect(**db, autocommit=True)

    def known_ids(self, event_ids):
        rows = self.conn.execute(
            "SELECT event_id::text FROM processed_events WHERE event_id = ANY(%s::uuid[])",
            (list(event_ids),),
        )
        return {row[0] for row in rows}

    def save(self, batch):
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.execute(
                "INSERT INTO processed_events (event_id) SELECT unnest(%s::uuid[])",
                (list(batch.event_ids),),
            )
            cur.executemany(
                UPSERT_WINDOW,
                [
                    (
                        from_ms(window.start_ms),
                        from_ms(window.end_ms),
                        bus_id,
                        window.count,
                        window.total,
                        window.average,
                        window.closed,
                    )
                    for (bus_id, _), window in batch.windows.items()
                ],
            )
            cur.executemany(
                INSERT_LATE,
                [
                    (
                        event.event_id,
                        event.bus_id,
                        from_ms(event.event_ms),
                        event.speed,
                        from_ms(window_start),
                        from_ms(watermark),
                    )
                    for event, window_start, watermark in batch.late
                ],
            )
            cur.executemany(INSERT_DEAD, batch.dead)
            cur.executemany(
                UPSERT_BUS,
                [
                    (bus_id, topic, partition, from_ms(max_event_ms))
                    for bus_id, (topic, partition, max_event_ms) in batch.buses.items()
                ],
            )
            cur.executemany(
                UPSERT_OFFSET,
                [
                    (topic, partition, offset)
                    for (topic, partition), offset in batch.offsets.items()
                ],
            )

    def next_offset(self, topic, partition):
        row = self.conn.execute(
            "SELECT next_offset FROM partition_offsets WHERE topic = %s AND kafka_partition = %s",
            (topic, partition),
        ).fetchone()
        return None if row is None else row[0]

    def load_buses(self, topic, partition):
        buses = {}
        for bus_id, max_event_time in self.conn.execute(
            "SELECT bus_id, max_event_time FROM bus_state"
            " WHERE topic = %s AND kafka_partition = %s",
            (topic, partition),
        ):
            buses[bus_id] = (to_ms(max_event_time), [])
        for bus_id, start, end, count, total in self.conn.execute(
            "SELECT bus_id, window_start, window_end, event_count, speed_sum"
            " FROM window_results JOIN bus_state USING (bus_id)"
            " WHERE topic = %s AND kafka_partition = %s AND NOT is_closed",
            (topic, partition),
        ):
            buses[bus_id][1].append(Window(to_ms(start), to_ms(end), count, total))
        return buses

    def close(self):
        self.conn.close()
