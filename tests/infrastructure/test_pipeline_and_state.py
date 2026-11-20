import math
from datetime import datetime, timedelta, timezone

import pytest
from data_tools.localization import CanonicalName as C

from pipeline.pipeline import Pipeline, StageFailed
from stage.memory import Memory
from stage.stage import Source, Stage
from stage.trigger import Every, Once, OnUpdate
from state.frame import Frame
from state.state import State

T = datetime(2026, 7, 1, 12, 0, 0, tzinfo=timezone.utc)


class FixedSource(Source):
    def __init__(self, values):
        super().__init__(name="Source", outputs=list(values), trigger=Every(hz=5))
        self.values = values

    def run(self, inputs):
        return Frame(inputs.timestamp, dict(self.values))


def make_stage(name, inputs, outputs, fn, trigger=Every(hz=5)):
    return type(name, (Stage,), {
        "stage_name": name, "inputs": inputs, "outputs": outputs, "trigger": trigger,
        "run": lambda self, frame: fn(frame),
    })()


def double(frame):
    return Frame(frame.timestamp, {C.PackPower: 2 * frame.read(C.PackVoltage)})


def test_state_holds_latest_values_including_nan():
    state = State()
    with pytest.raises(KeyError):
        state.as_frame([C.PackVoltage], T)

    state.update({C.PackVoltage: 1.0, C.PackCurrent: 2.0})
    assert state.as_frame([C.PackVoltage], T).read(C.PackVoltage) == 1.0

    state.update({C.PackVoltage: math.nan})
    assert math.isnan(state.as_frame([C.PackVoltage], T).read(C.PackVoltage))


def test_state_snapshot_restores_with_plain_string_keys():
    state = State()
    state.update({C.PackVoltage: 1.5, C.MotorEfficiency: float("inf"), C.PackCurrent: math.nan})

    restored = State()
    restored.restore(state.snapshot())

    frame = restored.as_frame([C.PackVoltage, C.MotorEfficiency], T)
    assert frame.read(C.PackVoltage) == 1.5 and frame.read(C.MotorEfficiency) == float("inf")
    assert math.isnan(restored.as_frame([C.PackCurrent], T).read(C.PackCurrent))


def test_pipeline_runs_stages_in_order_and_yields_their_frames():
    source = FixedSource({C.PackVoltage: 3.0})
    pipeline = Pipeline([source, make_stage("Double", [C.PackVoltage], [C.PackPower], double)], Every(hz=5))
    state = State()

    frames = list(pipeline.run(state, T))

    assert [dict(frame) for frame in frames] == [{C.PackVoltage: 3.0}, {C.PackPower: 6.0}]
    assert all(frame.timestamp == T for frame in frames)
    assert pipeline.name == "Source -> Double"


def test_a_stage_waits_for_an_input_that_hasnt_been_produced_yet():
    state = State()
    reader = make_stage("Double", [C.PackVoltage], [C.PackPower], double)

    assert list(Pipeline([reader], Every(hz=5)).run(state, T)) == []
    assert C.PackPower not in state


def test_nan_carries_through_and_is_stored():
    """ A stage given NaN runs, and NaN reaches the writer like any value: whoever reads the database sees it. """
    source = FixedSource({C.PackVoltage: math.nan, C.PackCurrent: 2.0})
    seen = []

    def reader(frame):
        seen.append(frame.read(C.PackPower))
        return Frame(frame.timestamp, {C.MotorPower: 1.0})

    pipeline = Pipeline([
        source,
        make_stage("Double", [C.PackVoltage], [C.PackPower], double),
        make_stage("Reader", [C.PackPower], [C.MotorPower], reader),
    ], Every(hz=5))
    state = State()

    frames = [dict(frame) for frame in pipeline.run(state, T)]
    assert [sorted(map(str, frame)) for frame in frames] == [["PackCurrent", "PackVoltage"], ["PackPower"], ["MotorPower"]]
    assert math.isnan(frames[1][C.PackPower]) and frames[2] == {C.MotorPower: 1.0}
    assert len(seen) == 1 and math.isnan(seen[0])


@pytest.mark.parametrize("values, message", [
    ({}, "didn't return its declared output"),
    ({C.PackPower: None}, "return math.nan"),
    ({C.PackPower: math.inf}, "returned infinity"),
    ({C.PackPower: 1.0, C.MotorPower: 2.0}, "doesn't declare"),
])
def test_a_stage_breaking_its_contract_stops_the_run(values, message):
    state = State({C.PackVoltage: 1.0})
    stage = make_stage("Broken", [C.PackVoltage], [C.PackPower], lambda frame: Frame(frame.timestamp, values))

    with pytest.raises(StageFailed, match=f"Stage Broken failed at 2026-07-01 12:00:00.000000 UTC: .*{message}"):
        list(Pipeline([stage], Every(hz=5)).run(state, T))


@pytest.mark.parametrize("run, message", [
    (lambda frame: {C.PackPower: 1.0}, "must return a Frame"),
    (lambda frame: Frame(frame.timestamp + timedelta(seconds=1), {C.PackPower: 1.0}), "not its inputs' timestamp"),
])
def test_a_stage_must_return_a_frame_at_its_inputs_timestamp(run, message):
    state = State({C.PackVoltage: 1.0})
    stage = make_stage("Broken", [C.PackVoltage], [C.PackPower], run)

    with pytest.raises(StageFailed, match=f"Stage Broken failed at 2026-07-01 12:00:00.000000 UTC: .*{message}"):
        list(Pipeline([stage], Every(hz=5)).run(state, T))


def test_a_stage_that_raises_stops_the_run():
    """ A stage's error is a bug for a developer to look at, not something to carry on past. """
    def explode(frame):
        raise ZeroDivisionError("boom")

    good = make_stage("Double", [C.PackVoltage], [C.PackPower], double)
    bad = make_stage("Bad", [C.PackVoltage], [C.MotorPower], explode)
    after = make_stage("After", [C.PackVoltage], [C.ArrayPower], lambda frame: Frame(frame.timestamp, {C.ArrayPower: 1.0}))
    produced = []

    with pytest.raises(StageFailed, match="Stage Bad failed .* ZeroDivisionError: boom") as raised:
        for frame in Pipeline([good, bad, after], Every(hz=5)).run(State({C.PackVoltage: 1.0}), T):
            produced.append(dict(frame))

    assert produced == [{C.PackPower: 2.0}]
    assert isinstance(raised.value.__cause__, ZeroDivisionError) and raised.value.stage_name == "Bad"


def test_a_failing_source_ends_the_run():
    class Broken(Source):
        def run(self, inputs):
            raise RuntimeError("telemetry is gone")

    source = Broken(name="Source", outputs=[C.PackVoltage], trigger=Every(hz=5))
    with pytest.raises(RuntimeError, match="telemetry is gone"):
        list(Pipeline([source], Every(hz=5)).run(State(), T))


def test_a_triggered_stage_runs_only_when_a_watched_input_is_written():
    voltage = FixedSource({C.PackVoltage: 1.0})
    current = FixedSource({C.PackCurrent: 2.0})
    triggered = make_stage("OnVoltage", [C.PackVoltage, C.PackCurrent], [C.PackPower],
                           lambda frame: Frame(frame.timestamp, {C.PackPower: frame.read(C.PackVoltage)}), OnUpdate(C.PackVoltage))
    watched = {"OnVoltage": frozenset({C.PackVoltage})}
    state = State()

    assert len(list(Pipeline([current, voltage, triggered], Every(hz=5), watched=watched).run(state, T))) == 3

    # Only the unwatched input updates: it doesn't run, and keeps the output it last produced
    assert len(list(Pipeline([current, triggered], Every(hz=5), watched=watched).run(state, T))) == 1
    assert state.as_frame([C.PackPower], T).read(C.PackPower) == 1.0


def test_a_once_stage_runs_a_single_time():
    source = FixedSource({C.PackVoltage: 3.0})
    once = make_stage("First", [C.PackVoltage], [C.PackPower], double, Once())
    pipeline = Pipeline([source, once], Every(hz=5), watched={"First": frozenset({C.PackVoltage})})
    state = State()

    assert len(list(pipeline.run(state, T))) == 2
    assert len(list(pipeline.run(state, T))) == 1
    assert pipeline.ledger.once_done == {"First"}


def test_emitted_debug_values_travel_with_the_frame():
    class Emitting(Stage):
        stage_name = "Emitting"
        inputs = [C.PackVoltage]
        outputs = [C.PackPower]
        trigger = Every(hz=5)
        memory = Memory()

        def run(self, inputs):
            self.context.emit("half", inputs.read(C.PackVoltage) / 2)
            return Frame(inputs.timestamp, {C.PackPower: 1.0})

    (frame,) = Pipeline([Emitting()], Every(hz=5)).run(State({C.PackVoltage: 4.0}), T)
    assert dict(frame) == {C.PackPower: 1.0} and frame.debug == {"Emitting.half": 2.0}


def test_emitting_infinity_is_an_error_but_nan_is_stored():
    from stage.context import StageContext

    context = StageContext()
    context.emit("missing", math.nan)
    assert math.isnan(context.take_emitted()["stage.missing"])
    with pytest.raises(ValueError, match="infinity"):
        context.emit("ratio", math.inf)
