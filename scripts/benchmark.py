import os
import tempfile
import time

from isolated import drop_schema, isolated_settings
from pipeline.consumer import create_consumer
from pipeline.producer import create_topic, prepare_files, replay


def main():
    os.environ["DATA_DIR"] = tempfile.mkdtemp()
    os.environ["REPLAY_SPEED"] = "0"
    os.environ["DURATION_MINUTES"] = "120"
    settings = isolated_settings("bench")
    try:
        prepare_files(settings)
        create_topic(settings)
        started = time.perf_counter()
        total = replay(settings)
        produced = time.perf_counter() - started

        consumer = create_consumer(settings)
        first = {}
        last_poll = {}
        handle = consumer.handle
        poll = consumer.poll

        def timed_handle(messages):
            first.setdefault("at", time.perf_counter())
            handle(messages)

        def timed_poll():
            poll_started = time.perf_counter()
            messages = poll()
            last_poll.update(seconds=time.perf_counter() - poll_started, size=len(messages))
            return messages

        consumer.handle = timed_handle
        consumer.poll = timed_poll
        consumer.run(stop_after=total)
        # The last poll gets less than a full batch, so it waits for the whole poll
        # timeout. The topic is empty then, so that wait is not consumer work.
        waited = last_poll["seconds"] if last_poll["size"] < settings.batch_size else 0.0
        elapsed = time.perf_counter() - first["at"] - waited
        consumer.kafka.close()
        consumer.store.close()

        timings = dict(consumer.timings)
        timings["kafka read and other"] = elapsed - sum(consumer.timings.values())
        print(f"events: {total}")
        print(f"batch size: {settings.batch_size}")
        print(f"producer: {total / produced:.0f} events/s")
        print(f"consumer: {total / elapsed:.0f} events/s ({elapsed:.2f} s)")
        print(f"  not counted: {waited:.2f} s waiting for the last partial batch")
        for name, seconds in timings.items():
            print(f"  {name}: {seconds:.2f} s ({seconds / elapsed:.0%})")
    finally:
        drop_schema(settings)


if __name__ == "__main__":
    main()
