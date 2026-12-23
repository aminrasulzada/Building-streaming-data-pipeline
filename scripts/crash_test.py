import os
import subprocess
import sys
import tempfile

import psycopg

from isolated import drop_schema, isolated_settings
from pipeline.config import load_settings
from pipeline.consumer import create_consumer
from pipeline.producer import create_topic, prepare_files, replay

TABLES = {
    "window_results": "window_start, bus_id",
    "late_events": "event_id",
    "dead_letters": "topic, kafka_partition, kafka_offset",
}
CRASHES = 5


def crashing_worker():
    consumer = create_consumer(load_settings())
    saved = []

    def crash_on_third_commit(batch):
        saved.append(batch)
        if len(saved) == 3:
            os._exit(137)
        commit(batch)

    commit = consumer.commit_offsets
    consumer.commit_offsets = crash_on_third_commit
    consumer.run()


def finish(settings, total):
    consumer = create_consumer(settings)
    done = consumer.store.conn.execute(
        "SELECT coalesce(sum(next_offset), 0) FROM partition_offsets"
    ).fetchone()[0]
    consumer.run(stop_after=total if settings.reprocess else total - done)
    consumer.kafka.close()
    consumer.store.close()


def read_tables(settings):
    with psycopg.connect(**settings.db) as conn:
        return {
            table: conn.execute(f"SELECT * FROM {table} ORDER BY {order}").fetchall()
            for table, order in TABLES.items()
        }


def compare(name, expected, actual):
    for table in TABLES:
        same = expected[table] == actual[table]
        print(f"{name}: {table}: {len(actual[table])} rows, identical={same}")
        if not same:
            sys.exit(1)


def main():
    os.environ["DATA_DIR"] = tempfile.mkdtemp()
    os.environ["REPLAY_SPEED"] = "0"
    clean = isolated_settings("clean")
    prepare_files(clean)
    create_topic(clean)
    total = replay(clean)
    finish(clean, total)
    expected = read_tables(clean)

    crashed = isolated_settings("crashed", topic=clean.topic)
    for attempt in range(1, CRASHES + 1):
        worker = subprocess.run([sys.executable, __file__, "worker"], timeout=120)
        print(f"crash {attempt}: exit code {worker.returncode}")
        if worker.returncode != 137:
            sys.exit(1)
    finish(crashed, total)
    compare("after crashes", expected, read_tables(crashed))

    os.environ["REPROCESS"] = "true"
    finish(load_settings(), total)
    compare("after processing everything twice", expected, read_tables(crashed))

    drop_schema(clean)
    drop_schema(crashed)
    print("RESULT: OK")


if __name__ == "__main__":
    if sys.argv[1:] == ["worker"]:
        crashing_worker()
    else:
        main()
