from dataclasses import dataclass


@dataclass
class Window:
    start_ms: int
    end_ms: int
    count: int = 0
    total: float = 0.0
    closed: bool = False

    @property
    def average(self):
        return self.total / self.count


class WindowAggregator:
    def __init__(self, window_ms, lateness_ms):
        self.window_ms = window_ms
        self.lateness_ms = lateness_ms
        self.open_windows = {}
        self.max_event_ms = {}
        self.changed = {}

    def window_start(self, event_ms):
        return event_ms - event_ms % self.window_ms

    def watermark(self, entity):
        newest = self.max_event_ms.get(entity)
        return None if newest is None else newest - self.lateness_ms

    def is_too_late(self, entity, event_ms):
        watermark = self.watermark(entity)
        window_end = self.window_start(event_ms) + self.window_ms
        return watermark is not None and window_end <= watermark

    def add(self, entity, event_ms, value):
        if self.is_too_late(entity, event_ms):
            return False
        start = self.window_start(event_ms)
        windows = self.open_windows.setdefault(entity, {})
        window = windows.setdefault(start, Window(start, start + self.window_ms))
        window.count += 1
        window.total += value
        self.changed[(entity, start)] = window
        if event_ms > self.max_event_ms.get(entity, event_ms - 1):
            self.max_event_ms[entity] = event_ms
            self.close_windows(entity)
        return True

    def close_windows(self, entity):
        watermark = self.watermark(entity)
        windows = self.open_windows[entity]
        for start in [s for s, w in windows.items() if w.end_ms <= watermark]:
            window = windows.pop(start)
            window.closed = True
            self.changed[(entity, start)] = window

    def restore(self, entity, max_event_ms, windows):
        self.max_event_ms[entity] = max_event_ms
        self.open_windows[entity] = {window.start_ms: window for window in windows}

    def take_changes(self):
        changed, self.changed = self.changed, {}
        return changed
