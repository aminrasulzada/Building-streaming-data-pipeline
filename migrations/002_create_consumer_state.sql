CREATE TABLE processed_events (
    event_id uuid PRIMARY KEY
);

CREATE TABLE bus_state (
    bus_id text PRIMARY KEY,
    topic text NOT NULL,
    kafka_partition integer NOT NULL,
    max_event_time timestamptz NOT NULL
);

CREATE TABLE partition_offsets (
    topic text NOT NULL,
    kafka_partition integer NOT NULL,
    next_offset bigint NOT NULL,
    PRIMARY KEY (topic, kafka_partition)
);
