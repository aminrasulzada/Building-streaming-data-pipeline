import sys
import tempfile
import time
from pathlib import Path

HEARTBEAT = Path(tempfile.gettempdir()) / "pipeline_heartbeat"
MAX_AGE_SECONDS = 30


def beat():
    HEARTBEAT.touch()


def is_alive():
    return HEARTBEAT.exists() and time.time() - HEARTBEAT.stat().st_mtime < MAX_AGE_SECONDS


if __name__ == "__main__":
    sys.exit(0 if is_alive() else 1)
