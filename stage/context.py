import logging
import math
from collections.abc import Callable
from datetime import datetime
from typing import Any


class StageLogger(logging.LoggerAdapter):
    """
    Stamps each record with the stage and the event time it was running at (which, catching up, isn't now).
    """

    def process(self, msg: Any, kwargs: Any) -> tuple[Any, Any]:
        context: StageContext = self.extra["context"]  # type: ignore[index,assignment]
        extra = kwargs.setdefault("extra", {})
        extra["stage"] = context.stage_name
        extra["data_ts"] = context.now
        if context.now is not None:
            msg = f"[{context.now:%H:%M:%S.%f}] {msg}"
        return msg, kwargs


class StageContext:
    """
    What a stage is told about its run, and how it reports back. Every stage has one, as ``self.context``:

    - ``event_name``, ``event_start``, ``event_end``: the event being processed (None in a bare unit test)
    - ``now``: the event time of the current run()
    - ``live``: whether the worker has caught up with the wall clock, rather than working through older telemetry
    - ``log``: a logger for the stage, kept with the run, where the dashboard shows it (see pipeline/run_log.py)
    - ``emit(name, value)``: record a number alongside the stage's outputs for debugging: an intermediate value, a
          residual, a branch taken. It's stored like a signal, named "<stage>.<name>", so it can be plotted and
          streamed like one, but no other stage can read it.
    """

    def __init__(
            self,
            *,
            event_name: str | None = None,
            event_start: datetime | None = None,
            event_end: datetime | None = None,
            is_live: Callable[[], bool] = lambda: False,
    ):
        self.event_name = event_name
        self.event_start = event_start
        self.event_end = event_end
        self.now: datetime | None = None
        self.stage_name = "stage"
        self._is_live = is_live
        self._emitted: dict[str, float] = {}
        self.log: logging.LoggerAdapter = StageLogger(logging.getLogger("sunbeam.stage"), {"context": self})

    def bind(self, stage_name: str) -> None:
        """ Called once the stage knows its name. """
        self.stage_name = stage_name
        self.log = StageLogger(logging.getLogger(f"sunbeam.stage.{stage_name}"), {"context": self})

    def copy(self) -> "StageContext":
        """ A fresh context for another stage of the same run: the same event and live flag, nothing else. """
        return StageContext(
            event_name=self.event_name, event_start=self.event_start, event_end=self.event_end, is_live=self._is_live,
        )

    @property
    def live(self) -> bool:
        return self._is_live()

    def emit(self, name: str, value: float) -> None:
        """ :raises ValueError: The value is infinite (NaN is fine: it's stored as "no value") """
        value = float(value)
        if math.isinf(value):
            raise ValueError(f"emit({name!r}) was given infinity; use math.nan for no value")
        self._emitted[f"{self.stage_name}.{name}"] = value

    def take_emitted(self) -> dict[str, float]:
        """ What the stage emitted since the last call; the pipeline collects it after each run(). """
        emitted, self._emitted = self._emitted, {}
        return emitted
