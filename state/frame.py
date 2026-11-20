from collections.abc import Iterator
from datetime import datetime

from data_tools.localization import CanonicalName


class FrameView:
    """ Read-only values of some signals at one instant: what a stage is given. """

    def __init__(self, timestamp: datetime, values: dict[CanonicalName, float] | None = None):
        self._values = {} if not values else values
        self.timestamp = timestamp

    def read(self, signal: CanonicalName) -> float:
        return self._values[signal]

    def __contains__(self, signal: CanonicalName) -> bool:
        return signal in self._values

    def __len__(self) -> int:
        return len(self._values)

    def __iter__(self) -> Iterator[tuple[CanonicalName, float]]:
        return iter(self._values.items())

    def __repr__(self):
        return f"Frame({self.timestamp}) with {len(self._values)} values"

    def __str__(self):
        internal_str = [f"{signal}: {value:.1f} \n" for signal, value in self._values.items()]
        return f"-- {self.timestamp} -- \n{''.join(internal_str)}"


class Frame(FrameView):
    """
    What a stage produces at one instant: ``Frame(inputs.timestamp, {Signal: value, ...})`` from run(), or built
    up with ``Frame.from_view(inputs)`` and ``write``. The pipeline hands it on to the writer with any debug values
    the stage emitted (see StageContext.emit), keyed by "<stage>.<name>".
    """

    def __init__(
            self,
            timestamp: datetime,
            values: dict[CanonicalName, float] | None = None,
            debug: dict[str, float] | None = None,
    ):
        super().__init__(timestamp, values)
        self.debug: dict[str, float] = debug or {}

    @classmethod
    def from_view(cls, view: FrameView) -> "Frame":
        """ An empty Frame at the same instant as ``view``. """
        return cls(view.timestamp)

    def write(self, signal: CanonicalName, value: float) -> None:
        self._values[signal] = value

    def as_view(self) -> FrameView:
        return FrameView(self.timestamp, values=self._values)
