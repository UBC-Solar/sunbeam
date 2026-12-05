import datetime
import logging
import math
import time
from collections.abc import Iterator, Mapping

from data_tools.localization import CanonicalName

from pipeline.timing import StageTimingStats
from stage.stage import Source, Stage
from stage.trigger import Every, Once
from state.frame import Frame
from state.state import State

logger = logging.getLogger("sunbeam.worker")

class StageFailed(RuntimeError):
    """ A stage's run() raised (or broke its contract). The run stops there: a stage's error is a bug, for a developer
    to look at, rather than something to carry on past. """

    def __init__(self, stage: Stage, timestamp: datetime.datetime, exc: Exception):
        super().__init__(
            f"Stage {stage.stage_name} failed at {timestamp:%Y-%m-%d %H:%M:%S.%f} UTC: {type(exc).__name__}: {exc}"
        )
        self.stage_name = stage.stage_name
        self.timestamp = timestamp


class StageLedger:
    """
    What the pipelines of one run know about their stages between ticks: which Once stages have run. Shared, since a
    triggered stage can belong to several pipelines.
    """

    def __init__(self) -> None:
        self.once_done: set[str] = set()


class Pipeline:
    """
    Stages that run together, in dependency order: those sharing a rate (``trigger``), then any triggered stages
    their outputs set off. See pipeline_generator.py for how stages are grouped.
    """

    def __init__(
            self,
            stages: list[Stage],
            trigger: Every | None,
            name: str | None = None,
            *,
            watched: Mapping[str, frozenset] | None = None,
            ledger: StageLedger | None = None,
    ):
        """
        :param stages: In the order they run
        :param trigger: The schedule the pipeline runs on; None for one the executor runs itself, once
        :param watched: For each triggered stage, by name, the signals whose updates run it
        :param name: How it's shown in logs and metrics; defaults to its stages, in order
        """
        self._stages = list(stages)
        self.trigger = trigger
        self.frequency: float = trigger.hz if trigger is not None else 0.0
        self.timing = StageTimingStats()
        self._watched = dict(watched or {})
        self.ledger = ledger or StageLedger()
        self.name = name or " -> ".join(self.stage_names)

    @property
    def stages(self) -> list[Stage]:
        return list(self._stages)

    @property
    def stage_names(self) -> list[str]:
        """ In the order they run. """
        return [stage.stage_name for stage in self._stages]

    def run(self, state: State, timestamp: datetime.datetime) -> Iterator[Frame]:
        """
        Run each stage that's due, yielding what each produced.

        :raises StageFailed: A stage raised, or returned something other than a Frame of its declared outputs
        """
        # Signals given a value so far in this run, which is what sets off triggered stages
        written: set = set()

        for stage in self._stages:
            name = stage.stage_name
            scheduled = isinstance(stage.trigger, Every)

            if not scheduled:
                if isinstance(stage.trigger, Once) and name in self.ledger.once_done:
                    continue
                if self._watched.get(name) and not (written & self._watched[name]):
                    continue

            try:
                inputs = state.as_frame(stage.inputs, timestamp)
            except KeyError:
                # An input hasn't been produced yet: only at the very start of a run, before its producer's first tick
                continue

            stage.context.now = timestamp
            start_ns = time.monotonic_ns()
            try:
                outputs = _checked_outputs(stage, stage.run(inputs), timestamp)
            except Exception as exc:
                # A source's errors (telemetry unreachable, a stop request while retrying) already say what happened
                if isinstance(stage, Source):
                    raise
                raise StageFailed(stage, timestamp, exc) from exc
            finally:
                self.timing.record(name, time.monotonic_ns() - start_ns)

            if isinstance(stage.trigger, Once):
                self.ledger.once_done.add(name)

            state.update(outputs)
            written.update(outputs)

            # Everything is stored, NaN included, so whoever reads the database can tell "no value" from "not run"
            yield Frame(timestamp, outputs, stage.context.take_emitted())

    def __repr__(self):
        return f"Pipeline({self.name}: {' -> '.join(self.stage_names)})"


def _checked_outputs(stage: Stage, frame, timestamp: datetime.datetime) -> dict[CanonicalName, float]:
    """ The values of the Frame run() returned, as floats, having checked them against the stage's declared
    outputs. """
    if not isinstance(frame, Frame):
        raise TypeError(
            f"run() must return a Frame of its outputs, Frame(inputs.timestamp, {{...}}), not {type(frame).__name__}"
        )
    if frame.timestamp != timestamp:
        raise ValueError(f"run() returned a Frame at {frame.timestamp}, not its inputs' timestamp {timestamp}")
    outputs = dict(frame)

    undeclared = [str(signal) for signal in outputs if signal not in stage.outputs]
    if undeclared:
        raise ValueError(f"run() returned {undeclared}, which the stage doesn't declare as outputs")

    missing = [str(signal) for signal in stage.outputs if signal not in outputs]
    if missing:
        raise ValueError(f"run() didn't return its declared output(s) {missing}; return math.nan for one with no value")

    nones = [str(signal) for signal, value in outputs.items() if value is None]
    if nones:
        raise ValueError(f"run() returned None for {nones}; return math.nan for an output with no value")

    checked = {signal: float(value) for signal, value in outputs.items()}
    infinite = [str(signal) for signal, value in checked.items() if math.isinf(value)]
    if infinite:
        raise ValueError(f"run() returned infinity for {infinite}; return math.nan for an output with no value")
    return checked
