import logging
import signal
import time

from confluent_kafka import (
    OFFSET_BEGINNING,
    Consumer,
    KafkaError,
    KafkaException,
    TopicPartition,
)

from pipeline.config import load_settings
from pipeline.health import beat
from pipeline.store import Batch, Store
from pipeline.validation import InvalidEvent, validate
from pipeline.windowing import WindowAggregator

log = logging.getLogger("consumer")

RETRIABLE = {KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError._PARTITION_EOF}


def printable(raw):
    if raw is None:
        return None
    return raw.decode("utf-8", errors="backslashreplace").replace("\x00", "\\x00")


class StreamConsumer:
    def __init__(self, settings, kafka, store):
        self.settings = settings
        self.kafka = kafka
        self.store = store
        self.running = True
        self.totals = {"events": 0, "late": 0, "dead": 0, "duplicates": 0}
        self.timings = {"process": 0.0, "database": 0.0, "commit": 0.0}
        self.reset_state()

    def reset_state(self):
        self.aggregator = WindowAggregator(self.settings.window_ms, self.settings.lateness_ms)

    def on_assign(self, kafka, partitions):
        self.reset_state()
        for item in partitions:
            offset = self.store.next_offset(item.topic, item.partition)
            if offset is None or self.settings.reprocess:
                offset = OFFSET_BEGINNING
            item.offset = offset
            buses = self.store.load_buses(item.topic, item.partition)
            for bus_id, (max_event_ms, windows) in buses.items():
                self.aggregator.restore(bus_id, max_event_ms, windows)
            log.info("partition %s starts at offset %s", item.partition, offset)
        kafka.assign(partitions)

    def on_revoke(self, kafka, partitions):
        self.reset_state()

    def build_batch(self, messages):
        batch = Batch()
        parsed = []
        for message in messages:
            position = (message.topic(), message.partition())
            batch.offsets[position] = message.offset() + 1
            try:
                parsed.append((position, validate(message.value())))
            except InvalidEvent as error:
                batch.dead.append(
                    (
                        *position,
                        message.offset(),
                        printable(message.key()),
                        printable(message.value()),
                        str(error),
                    )
                )

        known = self.store.known_ids({event.event_id for _, event in parsed})
        for position, event in parsed:
            if event.event_id in known or event.event_id in batch.event_ids:
                self.totals["duplicates"] += 1
                continue
            batch.event_ids.add(event.event_id)
            if not self.aggregator.add(event.bus_id, event.event_ms, event.speed):
                batch.late.append(
                    (
                        event,
                        self.aggregator.window_start(event.event_ms),
                        self.aggregator.watermark(event.bus_id),
                    )
                )
            batch.buses[event.bus_id] = (
                *position,
                self.aggregator.max_event_ms[event.bus_id],
            )
        batch.windows = self.aggregator.take_changes()
        self.totals["events"] += len(messages)
        self.totals["late"] += len(batch.late)
        self.totals["dead"] += len(batch.dead)
        return batch

    def commit_offsets(self, batch):
        self.kafka.commit(
            offsets=[
                TopicPartition(topic, partition, offset)
                for (topic, partition), offset in batch.offsets.items()
            ],
            asynchronous=False,
        )

    def handle(self, messages):
        started = time.perf_counter()
        batch = self.build_batch(messages)
        processed = time.perf_counter()
        self.store.save(batch)
        saved = time.perf_counter()
        self.commit_offsets(batch)
        self.timings["process"] += processed - started
        self.timings["database"] += saved - processed
        self.timings["commit"] += time.perf_counter() - saved

    def poll(self):
        messages = []
        for message in self.kafka.consume(self.settings.batch_size, timeout=0.5):
            error = message.error()
            if error is None:
                messages.append(message)
            elif error.code() not in RETRIABLE:
                raise KafkaException(error)
        return messages

    def run(self, stop_after=None):
        self.kafka.subscribe(
            [self.settings.topic], on_assign=self.on_assign, on_revoke=self.on_revoke
        )
        last_log = time.monotonic()
        while self.running:
            messages = self.poll()
            if messages:
                self.handle(messages)
            beat()
            if messages and time.monotonic() - last_log > 5:
                log.info("totals %s", self.totals)
                last_log = time.monotonic()
            if stop_after is not None and self.totals["events"] >= stop_after:
                break
        log.info("stopped, totals %s", self.totals)

    def stop(self, *_):
        self.running = False


def create_consumer(settings):
    kafka = Consumer(
        {
            "bootstrap.servers": settings.bootstrap_servers,
            "group.id": settings.group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "session.timeout.ms": 10000,
            "topic.metadata.refresh.interval.ms": 5000,
        }
    )
    return StreamConsumer(settings, kafka, Store(settings.db))


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    consumer = create_consumer(load_settings())
    signal.signal(signal.SIGTERM, consumer.stop)
    signal.signal(signal.SIGINT, consumer.stop)
    try:
        consumer.run()
    finally:
        consumer.kafka.close()
        consumer.store.close()


if __name__ == "__main__":
    main()
