import json
import re
import sys
import uuid

import pandas as pd
import psycopg

from pipeline.config import load_settings


def parse(payload):
    try:
        data = json.loads(payload)
        time = pd.Timestamp(data["event_time"])
        speed = data["speed_kmh"]
        valid = (
            time.tzinfo is not None
            and re.fullmatch(r"BUS-\d{3}", data["bus_id"])
            and isinstance(speed, (int, float))
            and 0 <= speed <= 120
        )
        if not valid:
            return None
        return str(uuid.UUID(data["event_id"])), data["bus_id"], time, float(speed)
    except (ValueError, KeyError, TypeError):
        return None


def expected_tables(settings):
    lines = pd.read_json(settings.stream_file, lines=True, dtype=False, convert_dates=False)
    parsed = lines["payload"].map(parse)
    dead = set(lines.loc[parsed.isna(), "payload"])
    events = pd.DataFrame(
        parsed.dropna().tolist(), columns=["event_id", "bus_id", "event_time", "speed"]
    )
    window = pd.Timedelta(milliseconds=settings.window_ms)
    lateness = pd.Timedelta(milliseconds=settings.lateness_ms)
    events["window_start"] = events["event_time"].dt.floor(window)
    newest = events.groupby("bus_id")["event_time"].cummax()
    newest_before = newest.groupby(events["bus_id"]).shift()
    expired = events["window_start"] + window <= newest_before - lateness
    out_of_order = events["event_time"] < newest_before
    results = (
        events[~expired]
        .groupby(["window_start", "bus_id"])["speed"]
        .agg(event_count="count", avg_speed="mean")
    )
    late = set(events.loc[expired, "event_id"])
    return results, late, dead, len(lines), int(out_of_order.sum())


def actual_tables(settings):
    with psycopg.connect(**settings.db) as conn:
        conn.execute("SET TIME ZONE 'UTC'")
        rows = conn.execute(
            "SELECT window_start, bus_id, event_count, avg_speed FROM window_results"
        ).fetchall()
        late = {r[0] for r in conn.execute("SELECT event_id::text FROM late_events")}
        dead = {r[0] for r in conn.execute("SELECT payload FROM dead_letters")}
    results = pd.DataFrame(rows, columns=["window_start", "bus_id", "event_count", "avg_speed"])
    results["window_start"] = pd.to_datetime(results["window_start"], utc=True)
    return results.set_index(["window_start", "bus_id"]), late, dead


def main():
    settings = load_settings()
    expected, late, dead, total, out_of_order = expected_tables(settings)
    actual, actual_late, actual_dead = actual_tables(settings)

    merged = expected.join(actual, how="outer", lsuffix="_file", rsuffix="_db")
    count_errors = merged[merged["event_count_file"] != merged["event_count_db"]]
    gap = (merged["avg_speed_file"] - merged["avg_speed_db"]).abs()
    average_errors = merged[~(gap < 1e-6)]

    print(f"events in replay file: {total}")
    print(f"out of order: {out_of_order} ({out_of_order / total:.2%})")
    print(f"malformed: {len(dead)} ({len(dead) / total:.2%})")
    print(f"windows: file={len(expected)} db={len(actual)}")
    print(
        f"events in windows: file={expected['event_count'].sum()} db={actual['event_count'].sum()}"
    )
    print(f"late events: file={len(late)} db={len(actual_late)}")
    print(f"dead letters: file={len(dead)} db={len(actual_dead)}")
    print(f"window count mismatches: {len(count_errors)}")
    print(f"window average mismatches: {len(average_errors)}")

    ok = count_errors.empty and average_errors.empty and late == actual_late and dead == actual_dead
    print("RESULT: OK" if ok else "RESULT: MISMATCH (is the consumer finished?)")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
