from datetime import datetime, timezone

import numpy as np
import pytest
from data_tools.localization import CanonicalName

from stage.context import StageContext
from stage.memory import Memory
from stage.stage import Source, Stage
from stage.trigger import Every, Once, OnUpdate
from state.frame import Frame
from state.codec import CheckpointCodec


class Counter(Stage):
    stage_name = "Counter"
    inputs = [CanonicalName.PackVoltage]
    outputs = [CanonicalName.PackPower]
    trigger = Every(hz=5)
    memory = Memory(count=0, last=None)

    def run(self, inputs):
        self.memory.count += 1
        self.memory.last = inputs.timestamp
        return Frame(inputs.timestamp, {CanonicalName.PackPower: self.memory.count})


def test_a_stage_must_declare_its_contract():
    class NoTrigger(Stage):
        stage_name = "NoTrigger"
        inputs = []
        outputs = []

        def run(self, inputs):
            return Frame(inputs.timestamp)

    class BadTrigger(NoTrigger):
        trigger = 5

    with pytest.raises(TypeError, match="must declare 'trigger'"):
        NoTrigger()
    with pytest.raises(TypeError, match="trigger must be"):
        BadTrigger()
    with pytest.raises(TypeError, match="memory must be"):
        class BadMemory(NoTrigger):
            memory = {"count": 0}


def test_a_subclass_inherits_the_contract():
    class Faster(Counter):
        trigger = Every(hz=10)

    assert Faster().stage_name == "Counter" and Faster().trigger.hz == 10


def test_init_must_call_super():
    class Forgetful(Counter):
        def __init__(self, context=None):
            self.config = 1

    with pytest.raises(TypeError, match=r"must call super\(\).__init__"):
        Forgetful()


def test_each_instance_has_its_own_memory():
    first, second = Counter(), Counter()
    first.memory.count = 5
    assert second.memory.count == 0 and Counter.memory.count == 0


def test_state_outside_memory_is_refused():
    """ Otherwise a resumed worker would silently start without it. """
    class Sneaky(Counter):
        def run(self, inputs):
            self.total = 1
            return Frame(inputs.timestamp, {CanonicalName.PackPower: 1})

    with pytest.raises(AttributeError, match="must be a field of its `memory`"):
        Sneaky().run(None)

    stage = Counter()
    with pytest.raises(AttributeError, match="no field 'cuont'"):
        stage.memory.cuont = 1


def test_memory_survives_a_snapshot_including_datetimes_and_nonfinite_floats():
    stage = Counter()
    stage.memory.count = np.float64("nan")
    stage.memory.last = datetime(2026, 7, 1, 12, tzinfo=timezone.utc)

    snapshot = stage.memory.snapshot()
    assert CheckpointCodec.encode(snapshot) == snapshot  # already plain JSON

    restored = Counter()
    restored.memory.restore(snapshot)
    assert np.isnan(restored.memory.count)
    assert restored.memory.last == stage.memory.last


def test_memory_rejects_what_cant_be_stored_and_fields_that_dont_match():
    with pytest.raises(TypeError, match="Memory field 'spline'"):
        Memory(spline=object())

    stage = Counter()
    stage.memory.last = object()
    with pytest.raises(TypeError, match="Memory field 'last'"):
        stage.memory.snapshot()

    with pytest.raises(ValueError, match="now declares"):
        Counter().memory.restore({"count": 1})


def test_triggers():
    assert Every(hz=4).period_s == 0.25
    with pytest.raises(ValueError):
        Every(hz=0)
    assert OnUpdate(CanonicalName.PackPower).signals == (CanonicalName.PackPower,)
    assert OnUpdate() == OnUpdate() and Once() == Once()


def test_context_names_the_logger_and_collects_emitted_values(caplog):
    context = StageContext(event_name="e")
    stage = Counter(context)
    context.now = datetime(2026, 7, 1, 12, 0, 0, 500000, tzinfo=timezone.utc)

    with caplog.at_level("INFO", logger="sunbeam.stage"):
        stage.context.log.warning("odd value %s", 3)
    stage.context.emit("residual", 0.25)

    record = caplog.records[-1]
    assert record.name == "sunbeam.stage.Counter"
    assert record.stage == "Counter" and record.data_ts == context.now
    assert "12:00:00.500000" in record.getMessage() and "odd value 3" in record.getMessage()
    assert context.take_emitted() == {"Counter.residual": 0.25}
    assert context.take_emitted() == {}


def test_a_source_is_given_its_identity_per_instance():
    class Fake(Source):
        def run(self, inputs):
            return Frame(inputs.timestamp)

    source = Fake(name="Ingress_5Hz", outputs=[CanonicalName.PackVoltage], trigger=Every(hz=5))
    assert (source.stage_name, list(source.inputs)) == ("Ingress_5Hz", [])
    assert source.context.stage_name == "Ingress_5Hz"
