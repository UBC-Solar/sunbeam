import threading
import time
from collections.abc import Callable

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from db.sunbeamdb.models import Event, EventStatus, Sample

# An event's status and when a worker last wrote its checkpoint (see event_service.progress_of): its samples
# can't have changed while these haven't, unless it's being written
Progress = tuple[EventStatus, object]

# How stale an event's count may be while a worker is writing it
REFRESH_INTERVAL_S = 5.0


class SampleCounts:
    """
    How many samples each event has, for the dashboard's events table.

    Counting a big event's rows isn't free, and the dashboard asks every few seconds, so each count is kept until it
    can have changed: an event being written (ONGOING) is recounted at most every REFRESH_INTERVAL_S, and any other
    event only when its progress changes (a run starting or finishing).
    """

    def __init__(self, monotonic: Callable[[], float] = time.monotonic):
        self._monotonic = monotonic
        self._lock = threading.Lock()

        # event id -> (progress when counted, count, when counted)
        self._counts: dict[int, tuple[Progress, int, float]] = {}

    def count(self, db: Session, event: Event, progress: Progress) -> int:
        with self._lock:
            cached = self._counts.get(event.id)
            now = self._monotonic()

            if cached is not None:
                counted_for, count, counted_at = cached
                ongoing = progress[0] == EventStatus.ONGOING

                if ongoing and counted_for[0] == EventStatus.ONGOING and now - counted_at < REFRESH_INTERVAL_S:
                    return count

                if not ongoing and counted_for == progress:
                    return count

            count = db.scalar(select(func.count()).select_from(Sample).where(Sample.event_id == event.id)) or 0
            self._counts[event.id] = (progress, count, now)
            return count
