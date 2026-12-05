from datetime import datetime, timezone

import pytest
from data_tools.localization import CanonicalName as C

from pipeline.pipeline_generator import InfluxIngressFactory, PipelinePlan, StageGraph
from stage.context import StageContext
from stage.stage import Source, Stage
from stage.stage_library import StageLibrary
from stage.trigger import Every, Once, OnUpdate
from state.frame import Frame

START = datetime(2024, 7, 16, 15, 0, 0, tzinfo=timezone.utc)


def stage(name, inputs, outputs, trigger=Every(hz=5)):
    return type(name, (Stage,), {
        "stage_name": name, "inputs": inputs, "outputs": outputs, "trigger": trigger,
        "run": lambda self, frame: Frame(frame.timestamp),
    })()


class FakeSource(Source):
    def run(self, inputs):
        return Frame(inputs.timestamp)


def source(hz, outputs):
    return FakeSource(name=f"Ingress_{hz:g}Hz", outputs=outputs, trigger=Every(hz=hz))


def names(plan):
    return {pipeline.name: pipeline.stage_names for pipeline in plan.pipelines}


def test_graph_rejects_duplicate_producers_duplicate_names_and_cycles():
    with pytest.raises(ValueError, match="produced by multiple nodes"):
        StageGraph([stage("A", [], [C.PackPower]), stage("B", [], [C.PackPower])])
    with pytest.raises(ValueError, match="used by multiple nodes"):
        StageGraph([stage("A", [], [C.PackPower]), stage("A", [], [C.MotorPower])])
    with pytest.raises(ValueError, match="not a DAG"):
        StageGraph([stage("A", [C.MotorPower], [C.PackPower]), stage("B", [C.PackPower], [C.MotorPower])])


def test_ingress_is_needed_for_whatever_no_stage_produces():
    stages = [stage("A", [C.PackVoltage, C.PackCurrent], [C.PackPower]), stage("B", [C.PackPower], [C.MotorPower])]
    assert StageGraph(stages).external_inputs == [C.PackCurrent, C.PackVoltage]


def test_stages_group_by_rate_with_ingress_first_and_producers_before_readers():
    a = stage("A", [C.PackVoltage], [C.PackPower])
    b = stage("B", [C.PackPower], [C.MotorPower])
    fast = stage("Fast", [C.MotorPower], [C.ArrayPower], Every(hz=10))
    other = stage("Other", [C.PackCurrent], [C.MotorEfficiency])

    plan = PipelinePlan.from_stages([source(1, [C.PackVoltage]), source(5, [C.PackCurrent]), fast, other, b, a])

    assert names(plan) == {
        "Ingress 1 Hz": ["Ingress_1Hz"],
        "Ingress 5 Hz": ["Ingress_5Hz"],
        "5 Hz": ["A", "B"],
        "10 Hz": ["Fast"],
        "5 Hz #2": ["Other"],
    }
    # Run order at a shared instant: ingress, then A/B before the Fast stage that reads B's output
    order = [pipeline.name for pipeline in plan.pipelines]
    assert order.index("Ingress 1 Hz") < order.index("5 Hz") < order.index("10 Hz")
    assert len({id(pipeline.ledger) for pipeline in plan.pipelines}) == 1


def test_a_triggered_stage_joins_the_pipeline_that_sets_it_off():
    a = stage("A", [C.PackVoltage], [C.PackPower])
    on_power = stage("OnPower", [C.PackPower, C.PackCurrent], [C.MotorPower], OnUpdate(C.PackPower))
    chained = stage("Chained", [C.MotorPower], [C.ArrayPower], OnUpdate())

    plan = PipelinePlan.from_stages([source(1, [C.PackVoltage]), source(5, [C.PackCurrent]), chained, on_power, a])

    # Not the 5 Hz ingress pipeline: PackCurrent is read, but isn't what triggers OnPower
    assert names(plan) == {
        "Ingress 1 Hz": ["Ingress_1Hz"],
        "Ingress 5 Hz": ["Ingress_5Hz"],
        "5 Hz": ["A", "OnPower", "Chained"],
    }


def test_a_stage_triggered_by_telemetry_joins_its_ingress_pipeline():
    on_raw = stage("OnRaw", [C.PackVoltage], [C.PackPower], OnUpdate())
    plan = PipelinePlan.from_stages([source(1, [C.PackVoltage]), on_raw])
    assert names(plan) == {"Ingress 1 Hz": ["Ingress_1Hz", "OnRaw"]}


def test_once_stages_without_inputs_run_at_startup_and_those_with_inputs_are_triggered():
    constant = stage("Constant", [], [C.PackVoltage], Once())
    first = stage("First", [C.PackCurrent], [C.PackPower], Once())

    plan = PipelinePlan.from_stages([source(5, [C.PackCurrent]), constant, first])

    assert plan.startup is not None and plan.startup.stage_names == ["Constant"]
    assert names(plan) == {"Ingress 5 Hz": ["Ingress_5Hz", "First"]}
    assert [s.stage_name for s in plan.stages] == ["Constant", "Ingress_5Hz", "First"]


def test_invalid_triggers_are_rejected():
    with pytest.raises(ValueError, match="aren't among its inputs"):
        PipelinePlan.from_stages([source(1, [C.PackVoltage]), stage("Bad", [C.PackVoltage], [C.PackPower], OnUpdate(C.PackCurrent))])
    with pytest.raises(ValueError, match="has none"):
        PipelinePlan.from_stages([stage("Bad", [], [C.PackPower], OnUpdate())])
    with pytest.raises(ValueError, match="would never run"):
        PipelinePlan.from_stages([
            stage("Constant", [], [C.PackVoltage], Once()),
            stage("Orphan", [C.PackVoltage], [C.PackPower], OnUpdate()),
        ])


def test_influx_factory_makes_one_ingress_stage_per_signal_frequency_sharing_a_reader():
    library = StageLibrary("v3_0")
    context = StageContext(event_name="e", event_start=START)
    factory = InfluxIngressFactory(library, context, start=START, query=lambda start, stop: [])

    stages = [cls() for cls in library.get_stages_by_names(["PackPower"])]
    plan = PipelinePlan.from_stages([*factory.make_ingress(StageGraph(stages).external_inputs), *stages])

    assert names(plan) == {
        "Ingress 5 Hz": ["Ingress_5Hz"],
        "Ingress 1 Hz": ["Ingress_1Hz"],
        "5 Hz": ["PackPower"],
    }
    ingress = [s for s in plan.stages if s.stage_name.startswith("Ingress")]
    assert {tuple(s.outputs) for s in ingress} == {(C.PackCurrent,), (C.PackVoltage,)}
    assert len({id(s._reader) for s in ingress}) == 1  # type: ignore[attr-defined]
    assert all(s.context.event_name == "e" and s.context is not context for s in ingress)
    assert factory.live_delay_s == 1.0
