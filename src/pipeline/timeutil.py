from datetime import UTC, datetime, timedelta

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def to_ms(value):
    return (value - EPOCH) // timedelta(milliseconds=1)


def from_ms(value):
    return EPOCH + timedelta(milliseconds=value)
