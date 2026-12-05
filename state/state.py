import threading
from collections.abc import Iterable, Mapping
from datetime import datetime

from data_tools.localization import CanonicalName

from state.codec import CheckpointCodec
from state.frame import Frame, FrameView


class State:
    """
    The latest value of every signal. NaN is a value like any other here: a signal with no value at the moment (no
    telemetry point in its period, or its stage failed) is NaN, for the stages reading it to deal with. A signal is
    absent only until it's first produced, and stages reading it wait until then.
    """

    def __init__(self, values: dict[CanonicalName, float] | None = None):
        self._values = {} if not values else values
        self._lock = threading.RLock()

    def as_frame(self, signals: Iterable[CanonicalName], timestamp: datetime) -> FrameView:
        """ The values of ``signals``, as a frame at ``timestamp``.

        :raises KeyError: A signal has no value
        """
        with self._lock:
            frame = Frame(timestamp)
            for signal in signals:
                frame.write(signal, self._values[signal])
            return frame.as_view()

    def __contains__(self, signal: CanonicalName) -> bool:
        with self._lock:
            return signal in self._values

    def update(self, values: Mapping[CanonicalName, float]) -> None:
        with self._lock:
            self._values.update(values)

    def snapshot(self) -> dict:
        """ Every value, JSON-ready, for a checkpoint. """
        with self._lock:
            return {str(signal): CheckpointCodec.encode(value) for signal, value in self._values.items()}

    def restore(self, snapshot: Mapping) -> None:
        """ Replace every value with a snapshot's. CanonicalName is a str, so the plain-string keys read the same. """
        with self._lock:
            self._values = {signal: CheckpointCodec.decode(value) for signal, value in snapshot.items()}
