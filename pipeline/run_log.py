import logging
from collections.abc import Callable
from datetime import UTC, datetime

from pipeline.protocols import LogEntry


# Entries held while there's nowhere to write them yet (before the worker has claimed its event)
MAX_BUFFERED = 1000

# The level of the periodic timing and progress lines: apart from DEBUG, which is for stage developers, and below
# INFO. The run's log leaves them out (the dashboard shows them from the worker's metrics), and so does the output of
# a worker the server launched (see sunbeam.py).
METRICS = 15
logging.addLevelName(METRICS, "METRICS")


class RunLogHandler(logging.Handler):
    """
    Keeps the worker's logging with the run (see db RunLog), which is what the dashboard shows as the worker's log:
    everything, DEBUG included, but the periodic timing lines (METRICS), so it outlives the container and exists for
    workers started by hand.

    Until ``attach`` gives it somewhere to write, entries are held (startup and preflight happen before the worker
    has claimed its event), then written in order.
    """

    def __init__(self, sink: Callable[[LogEntry], None] | None = None):
        super().__init__(level=logging.DEBUG)
        self._sink = sink
        self._buffer: list[LogEntry] = []

    def attach(self, sink: Callable[[LogEntry], None]) -> None:
        """ Write everything held so far, and from now on each entry as it comes. """
        self._sink = sink
        buffered, self._buffer = self._buffer, []
        for entry in buffered:
            sink(entry)

    def detach(self) -> None:
        self._sink = None

    def emit(self, record: logging.LogRecord) -> None:
        try:
            if record.levelno == METRICS:
                return

            message = record.getMessage()
            if record.exc_info:
                message += "\n" + logging.Formatter().formatException(record.exc_info)

            entry = LogEntry(
                logged_at=datetime.fromtimestamp(record.created, UTC),
                level=record.levelname,
                source=getattr(record, "stage", None) or record.name,
                message=message,
                data_ts=getattr(record, "data_ts", None),
            )

            if self._sink is not None:
                self._sink(entry)

            elif len(self._buffer) < MAX_BUFFERED:
                self._buffer.append(entry)

        except Exception:
            self.handleError(record)
