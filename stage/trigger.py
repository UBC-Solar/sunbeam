"""
When a stage runs. A stage declares one as its ``trigger``; the pipeline generator and scheduler do the rest.

- ``Every(hz=5)``: on a fixed schedule, five times a second of event time.
- ``OnUpdate(SignalA, SignalB)``: whenever another stage writes one of those inputs, straight after that stage, at
  the same timestamp. ``OnUpdate()`` watches every input.
- ``Once()``: a single time: the first time all its inputs have values (at the start, if it has none).
"""
from dataclasses import dataclass

from data_tools.localization import CanonicalName


@dataclass(frozen=True)
class Every:
    hz: float

    def __post_init__(self) -> None:
        if not self.hz > 0:
            raise ValueError(f"Every(hz=...) must be positive, not {self.hz!r}")

    @property
    def period_s(self) -> float:
        return 1.0 / self.hz


@dataclass(frozen=True, init=False)
class OnUpdate:
    # The inputs whose updates run the stage; empty means all of them
    signals: tuple[CanonicalName, ...]

    def __init__(self, *signals: CanonicalName) -> None:
        object.__setattr__(self, "signals", tuple(signals))


@dataclass(frozen=True)
class Once:
    pass


Trigger = Every | OnUpdate | Once
