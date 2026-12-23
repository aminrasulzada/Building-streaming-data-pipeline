# Bus Speed Streaming Pipeline

**Full name:** Amin Rasulzade
**Student ID:** M2026200685

A streaming pipeline in Python, Apache Kafka and PostgreSQL. A producer replays bus speed events into Kafka. A consumer validates them, counts and averages them in tumbling windows per bus, and saves the results in PostgreSQL.

```
simulator -> data/stream.jsonl -> producer -> Kafka (bus-speeds) -> consumer -> PostgreSQL
```

## How to run

```
docker compose up --build
```

The student ID is set with `STUDENT_ID` in `docker-compose.yml`. The database password is generated on the first start and kept in a Docker volume, so it is never in the repository.

With the default speed, one hour of events is replayed in about one minute. When the producer log says `replay finished`, check the results:

```
docker compose run --rm consumer python scripts/verify.py
```

Look at the tables:

```
docker compose exec postgres psql -U buses -d buses -c "SELECT * FROM window_results LIMIT 10"
```

Kill the consumer during a replay and start it again:

```
docker compose kill consumer
docker compose up -d consumer
```

Other commands:

| Command | What it does |
|---|---|
| `docker compose run --rm consumer python scripts/crash_test.py` | crashes the consumer 5 times between the database write and the offset commit, then compares the tables with a clean run |
| `docker compose run --rm consumer python scripts/benchmark.py` | measures throughput |
| `docker compose down -v` | deletes all data |

Run `docker compose down -v` before changing `STUDENT_ID`, `SEED` or the fault settings, because the old results belong to the old stream.

Unit tests:

```
pip install -r requirements-dev.txt
pytest
```

## Event source

The source is a simulator I wrote (`src/pipeline/simulator.py`). It creates one hour of data for 20 buses. Each bus reports its speed about every 2 seconds, which gives about 36,000 events.

| Field | Meaning |
|---|---|
| `event_id` | unique UUID |
| `event_time` | event timestamp, ISO 8601 with timezone |
| `bus_id` | entity, for example `BUS-007` |
| `route` | bus route number |
| `speed_kmh` | numeric field that is aggregated |

The producer saves the clean events to `data/events.jsonl` and the exact replay stream, with faults, to `data/stream.jsonl`.

## Producer settings

| Variable | Default | Meaning |
|---|---|---|
| `REPLAY_SPEED` | 60 | 60 means one hour of data per minute, 0 means no waiting |
| `SEED` | 42 | the same seed always gives the same stream |
| `LATE_RATE` | 0.08 | share of events that arrive late |
| `EXPIRED_SHARE` | 0.3 | share of the late events that arrive after the window is closed |
| `MALFORMED_RATE` | 0.02 | share of malformed events |
| `DURATION_MINUTES` | 60 | length of the simulated data |

They can be changed like this: `REPLAY_SPEED=300 docker compose up`.

## Window and lateness

| Student ID mod 3 | Window | Allowed lateness |
|---|---|---|
| 0 | 30 s | 10 s |
| 1 | 60 s | 30 s |
| 2 | 120 s | 60 s |

2026200685 mod 3 is 1, so my window is 60 seconds and my allowed lateness is 30 seconds. The code calculates this from `STUDENT_ID` in `src/pipeline/config.py`.

The watermark of a bus is its newest event time minus the allowed lateness. A window is closed when its end is less than or equal to the watermark.

## Validation rules

An event is written to `dead_letters` with a reason if:

- it is not valid JSON or not a JSON object
- `event_id`, `event_time`, `bus_id` or `speed_kmh` is missing or null
- `event_id` is not a UUID
- `event_time` is not ISO 8601, has no timezone, is before 2020 or is more than 5 minutes in the future
- `bus_id` does not look like `BUS-001`
- `speed_kmh` is not a number or is outside 0 to 120

## Tables

| Table | Primary key | Content |
|---|---|---|
| `window_results` | `window_start, bus_id` | event count, speed sum, average speed, and whether the window is closed |
| `late_events` | `event_id` | events that came after their window was closed |
| `dead_letters` | `topic, kafka_partition, kafka_offset` | invalid messages and the reason |
| `processed_events` | `event_id` | IDs that were already processed, used to skip duplicates |
| `bus_state` | `bus_id` | newest event time per bus, used to restore the watermark |
| `partition_offsets` | `topic, kafka_partition` | next offset to read |

The last windows stay open (`is_closed = false`) when the replay ends, because no newer event moves the watermark. Their counts are already saved. The SQL is in `migrations/`.

## Delivery approach

Kafka delivery is at-least-once. For every batch, the consumer writes the results, the state and the next offset in one PostgreSQL transaction, and only then commits the offset to Kafka. Windows are upserted by window and bus, and repeated event IDs are skipped. So the result in PostgreSQL is effectively exactly-once. More details are in [DESIGN.md](DESIGN.md).

## Measurements

| | Batch size 1000 | Batch size 100 |
|---|---|---|
| Consumer throughput | about 100,000 events/s | about 57,000 events/s |
| Validation, duplicate check, windowing | 56% | 36% |
| Database write | 37% | 52% |
| Kafka commit | 3% | 10% |
| Reading from Kafka and other | 3% | 2% |

**How it was measured:** `scripts/benchmark.py` publishes 72,028 events without waiting and then measures the time from the first batch to the last commit. The last poll gets less than a full batch, so it waits 0.5 s for its timeout while the topic is already empty. The script does not count that wait. The second column was measured with `docker compose run --rm -e BATCH_SIZE=100 consumer python scripts/benchmark.py`. I ran each batch size three times. The results were 97,000 to 104,000 events/s with batch size 1000 and 56,300 to 57,000 events/s with batch size 100.

The machine was a laptop with an Apple M5 (4 performance and 6 efficiency cores) and 16 GB of memory. Docker ran in a Colima Linux VM with 4 CPUs and 6 GB of memory. PostgreSQL 16 and the Apache Kafka 3.9.1 broker from `docker-compose.yml` ran in containers in the same VM, so there was no real network between them.

**What limits it:** the consumer is one Python process, so it uses one CPU core. With large batches most time is spent in Python on parsing, validation and windowing. With small batches the database write becomes the biggest part, because there are more transactions. Reading from Kafka takes very little time, because the broker is local and all events are already in the topic. More consumers, up to 4, would help because the topic has 4 partitions.
