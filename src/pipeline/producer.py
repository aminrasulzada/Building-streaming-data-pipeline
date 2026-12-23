import json
import logging
import time

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from pipeline.config import load_settings
from pipeline.faults import build_stream
from pipeline.health import beat
from pipeline.simulator import generate_events

log = logging.getLogger("producer")


def write_lines(path, records):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as file:
        for record in records:
            file.write(json.dumps(record) + "\n")


def prepare_files(settings):
    events = generate_events(settings.seed, settings.buses, settings.duration_minutes)
    stream = build_stream(
        events,
        settings.seed,
        settings.window_ms,
        settings.lateness_ms,
        settings.late_rate,
        settings.expired_share,
        settings.malformed_rate,
    )
    write_lines(settings.events_file, events)
    write_lines(settings.stream_file, stream)
    log.info("saved %s events to %s", len(stream), settings.stream_file)


def create_topic(settings):
    admin = AdminClient({"bootstrap.servers": settings.bootstrap_servers})
    topic = NewTopic(settings.topic, settings.partitions, 1)
    try:
        admin.create_topics([topic])[settings.topic].result()
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def on_delivery(error, message):
    if error is not None:
        raise KafkaException(error)


def replay(settings):
    producer = Producer(
        {
            "bootstrap.servers": settings.bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 20,
        }
    )
    started = time.monotonic()
    first_arrival = None
    sent = 0
    with settings.stream_file.open(encoding="utf-8") as file:
        for line in file:
            record = json.loads(line)
            if first_arrival is None:
                first_arrival = record["arrival_ms"]
            if settings.replay_speed > 0:
                offset = (record["arrival_ms"] - first_arrival) / 1000
                due = started + offset / settings.replay_speed
                while (wait := due - time.monotonic()) > 0:
                    producer.poll(min(wait, 1))
                    beat()
            while True:
                try:
                    producer.produce(
                        settings.topic,
                        key=record["key"],
                        value=record["payload"],
                        on_delivery=on_delivery,
                    )
                    break
                except BufferError:
                    producer.poll(0.5)
            producer.poll(0)
            sent += 1
            if sent % 5000 == 0:
                beat()
                log.info("sent %s events", sent)
    if producer.flush(60) > 0:
        raise RuntimeError("some events were not delivered")
    log.info("replay finished, sent %s events", sent)
    return sent


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    settings = load_settings()
    beat()
    prepare_files(settings)
    create_topic(settings)
    replay(settings)


if __name__ == "__main__":
    main()
