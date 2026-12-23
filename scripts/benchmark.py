import os
import tempfile
import time

from isolated import drop_schema, isolated_settings
from pipeline.consumer import create_consumer
from pipeline.producer import create_topic, prepare_files, replay


def main():
    os.environ["DATA_DIR"] = tempfile.mkdtemp()
    os.environ["REPLAY_SPEED"] = "0"
    os.environ.setdefault("DURATION_MINUTES", "120")
    settings = isolated_settings("bench")
    try:
        prepare_files(settings)
        create_topic(settings)
        started = time.perf_counter()
        total = replay(settings)
        produced = time.perf_counter() - started

        consumer = create_consumer(settings)
        first = {}
        handle = consumer.handle

        def timed_handle(messages):
            first.setdefault("at", time.perf_counter())
            handle(messages)

        consumer.handle = timed_handle
        consumer.run(stop_after=total)
        elapsed = time.perf_counter() - first["at"]
        consumer.kafka.close()
        consumer.store.close()

        print(f"events: {total}")
        print(f"batch size: {settings.batch_size}")
        print(f"producer: {total / produced:.0f} events/s")
        print(f"consumer: {total / elapsed:.0f} events/s ({elapsed:.2f} s)")
        for name, seconds in consumer.timings.items():
            print(f"  {name}: {seconds:.2f} s ({seconds / elapsed:.0%})")
    finally:
        drop_schema(settings)


if __name__ == "__main__":
    main()
