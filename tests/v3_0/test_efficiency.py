import math
from datetime import datetime, timezone

from data_tools.localization import CanonicalName

from stage.v3_0.efficiency import Efficiency
from state.frame import FrameView

T = datetime(2024, 7, 16, 15, tzinfo=timezone.utc)


def run(power, speed):
    frame = FrameView(T, {CanonicalName.MotorPower: power, CanonicalName.VehicleSpeed: speed})
    return Efficiency().run(frame).read(CanonicalName.MotorEfficiency)


def test_efficiency_is_power_per_speed():
    assert run(1000.0, 20.0) == 50.0


def test_efficiency_has_no_value_while_stopped():
    assert math.isnan(run(1000.0, 0.0)) and math.isnan(run(0.0, 0.0))


def test_a_missing_input_gives_no_value():
    assert math.isnan(run(math.nan, 20.0)) and math.isnan(run(1000.0, math.nan))
