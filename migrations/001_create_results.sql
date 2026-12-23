CREATE TABLE window_results (
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    bus_id text NOT NULL,
    event_count integer NOT NULL CHECK (event_count > 0),
    speed_sum double precision NOT NULL,
    avg_speed double precision NOT NULL,
    is_closed boolean NOT NULL,
    PRIMARY KEY (window_start, bus_id)
);

CREATE INDEX window_results_open_idx ON window_results (bus_id) WHERE NOT is_closed;

CREATE TABLE late_events (
    event_id uuid PRIMARY KEY,
    bus_id text NOT NULL,
    event_time timestamptz NOT NULL,
    speed_kmh double precision NOT NULL,
    window_start timestamptz NOT NULL,
    watermark timestamptz NOT NULL
);

CREATE TABLE dead_letters (
    topic text NOT NULL,
    kafka_partition integer NOT NULL,
    kafka_offset bigint NOT NULL,
    message_key text,
    payload text,
    reason text NOT NULL,
    PRIMARY KEY (topic, kafka_partition, kafka_offset)
);
