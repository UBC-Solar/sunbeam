import functools
from abc import ABC, ABCMeta, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from data_tools.localization import CanonicalName

from stage.context import StageContext
from stage.memory import Memory
from stage.trigger import Every, Trigger
from state.frame import Frame, FrameView

_DECLARED = ("stage_name", "inputs", "outputs", "trigger")


@dataclass(frozen=True)
class HealthIssue:
    """ Something wrong right now, which the dashboard shows on the worker's health badge (see Stage.health). """
    subject: str  # What it's about, usually a signal such as "PackVoltage"
    problem: str  # What's wrong, short and capitalized, so issues with the same problem group: "No data"
    since: datetime | None = None  # When it started, in data time, if known


class _StageMeta(ABCMeta):
    def __call__(cls, *args: Any, **kwargs: Any) -> Any:
        stage = super().__call__(*args, **kwargs)

        if not hasattr(stage, "context"):
            raise TypeError(f"{cls.__name__}.__init__ must call super().__init__(context)")

        # Checked on the instance, so a class can declare these or (like Source) set them in __init__; inherited
        # counts, so an edition can subclass another edition's stage and change only what differs
        missing = [attribute for attribute in _DECLARED if not hasattr(stage, attribute)]

        if missing:
            raise TypeError(f"{cls.__name__} must declare {', '.join(map(repr, missing))}")
        if not isinstance(stage.trigger, Trigger):
            raise TypeError(f"{cls.__name__}.trigger must be Every(...), OnUpdate(...) or Once(), not {stage.trigger!r}")

        stage.context.bind(stage.stage_name)

        return stage


class Stage(ABC, metaclass=_StageMeta):
    """
    One step of a pipeline: reads ``inputs``, returns ``outputs``, when its ``trigger`` says. See docs/STAGES.md.

        class PackPower(Stage):
            stage_name = "PackPower"
            inputs = [CanonicalName.PackVoltage, CanonicalName.PackCurrent]
            outputs = [CanonicalName.PackPower]
            trigger = Every(hz=5)

            def run(self, inputs):
                power = inputs.read(CanonicalName.PackVoltage) * inputs.read(CanonicalName.PackCurrent)
                return Frame(inputs.timestamp, {CanonicalName.PackPower: power})
    """
    stage_name: str
    inputs: Sequence[CanonicalName]
    outputs: Sequence[CanonicalName]
    trigger: Trigger

    # What the stage remembers between runs; a stage that remembers something declares its own (see Memory)
    memory: Memory = Memory()

    def __init__(self, context: StageContext | None = None):
        self.context = context if context is not None else StageContext()
        self.memory = type(self).memory.fresh()

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)

        # While run() is running, the stage's attributes can't be set (see __setattr__)
        run = cls.__dict__.get("run")
        if run is not None and not getattr(run, "__isabstractmethod__", False):
            @functools.wraps(run)
            def guarded_run(self: "Stage", inputs: FrameView) -> Frame:
                object.__setattr__(self, "_running", True)

                try:
                    return run(self, inputs)
                finally:
                    object.__setattr__(self, "_running", False)

            setattr(cls, "run", guarded_run)

        if not isinstance(cls.memory, Memory):
            raise TypeError(f"{cls.__name__}.memory must be a Memory(...)")

    def health(self) -> Sequence[HealthIssue]:
        """
        What's wrong right now, if anything: shown on the dashboard while the worker runs, and gone from it once
        put right. Asked for every second or so, between ticks, so it should be cheap; derive it from ``memory``,
        so a resumed worker knows it too.

        This, not logging a warning, is how a stage says the run isn't healthy. A log line is a record of something
        that happened; an issue here is a condition that holds until the stage stops reporting it. A stage with
        something wrong enough that its outputs can't be trusted should raise instead, which stops the run.
        """
        return ()

    def __setattr__(self, name: str, value: Any) -> None:
        if self.__dict__.get("_running", False):
            raise AttributeError(
                f"{type(self).__name__}.run() set self.{name}. Anything a stage changes from one run to the next "
                f"must be a field of its `memory` (memory = Memory({name}=...)), or a worker resuming the event "
                f"would start without it."
            )

        super().__setattr__(name, value)

    @abstractmethod
    def run(self, inputs: FrameView) -> Frame:
        """
        Compute the outputs from the inputs (``inputs.read(signal)``, ``inputs.timestamp``), ``self.memory`` and
        whatever __init__ set up. Return them as a Frame at the inputs' timestamp, with every declared output
        (math.nan for one that has no value this time): ``return Frame(inputs.timestamp, {Signal: value, ...})``.

        Any input can be NaN: its telemetry had no point this tick, or the stage producing it had no value. NaN
        carries through arithmetic, so a stateless stage usually needs nothing special; a stage that accumulates
        (an integral, a filter) must check with math.isnan, or one missing value poisons everything after it.
        """


class Source(Stage, ABC):
    """
    A stage with no inputs that brings values in from outside (telemetry). The pipeline generator makes them, one
    per group of signals, so each instance is told its own name, outputs and trigger. They are the only stages
    that do I/O.
    """
    inputs: Sequence[CanonicalName] = ()

    def __init__(
            self,
            context: StageContext | None = None,
            *,
            name: str,
            outputs: Sequence[CanonicalName],
            trigger: Every,
    ):
        super().__init__(context)

        self.stage_name = name
        self.outputs = list(outputs)
        self.trigger = trigger
