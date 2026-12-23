import os
from dataclasses import dataclass
from pathlib import Path

WINDOW_RULES = {0: (30, 10), 1: (60, 30), 2: (120, 60)}


def window_rule(student_id):
    digits = "".join(char for char in str(student_id) if char.isdigit())
    return WINDOW_RULES[int(digits) % 3]


def read_password():
    path = os.getenv("POSTGRES_PASSWORD_FILE")
    if path:
        return Path(path).read_text().strip()
    return os.getenv("POSTGRES_PASSWORD", "")


@dataclass(frozen=True)
class Settings:
    student_id: str
    window_ms: int
    lateness_ms: int
    bootstrap_servers: str
    topic: str
    partitions: int
    group_id: str
    batch_size: int
    reprocess: bool
    data_dir: Path
    seed: int
    buses: int
    duration_minutes: int
    replay_speed: float
    late_rate: float
    expired_share: float
    malformed_rate: float
    db: dict

    @property
    def stream_file(self):
        return self.data_dir / "stream.jsonl"

    @property
    def events_file(self):
        return self.data_dir / "events.jsonl"


def load_settings():
    student_id = os.environ["STUDENT_ID"]
    window_seconds, lateness_seconds = window_rule(student_id)
    return Settings(
        student_id=student_id,
        window_ms=window_seconds * 1000,
        lateness_ms=lateness_seconds * 1000,
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        topic=os.getenv("KAFKA_TOPIC", "bus-speeds"),
        partitions=int(os.getenv("KAFKA_PARTITIONS", "4")),
        group_id=os.getenv("KAFKA_GROUP_ID", "bus-speed-aggregator"),
        batch_size=int(os.getenv("BATCH_SIZE", "1000")),
        reprocess=os.getenv("REPROCESS", "false").lower() == "true",
        data_dir=Path(os.getenv("DATA_DIR", "data")),
        seed=int(os.getenv("SEED", "42")),
        buses=int(os.getenv("BUSES", "20")),
        duration_minutes=int(os.getenv("DURATION_MINUTES", "60")),
        replay_speed=float(os.getenv("REPLAY_SPEED", "60")),
        late_rate=float(os.getenv("LATE_RATE", "0.08")),
        expired_share=float(os.getenv("EXPIRED_SHARE", "0.3")),
        malformed_rate=float(os.getenv("MALFORMED_RATE", "0.02")),
        db={
            "host": os.getenv("POSTGRES_HOST", "localhost"),
            "port": int(os.getenv("POSTGRES_PORT", "5432")),
            "dbname": os.getenv("POSTGRES_DB", "buses"),
            "user": os.getenv("POSTGRES_USER", "buses"),
            "password": read_password(),
            "options": f"-c search_path={os.getenv('POSTGRES_SCHEMA', 'public')}",
        },
    )
