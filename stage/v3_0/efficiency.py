import math

from data_tools.localization import CanonicalName

from stage.stage import Stage
from stage.trigger import Every
from state.frame import Frame, FrameView


class Efficiency(Stage):
    stage_name = "Efficiency"
    inputs = [CanonicalName.MotorPower, CanonicalName.VehicleSpeed]
    outputs = [CanonicalName.MotorEfficiency]
    trigger = Every(hz=5)

    def run(self, inputs: FrameView) -> Frame:
        motor_power = inputs.read(CanonicalName.MotorPower)
        vehicle_speed = inputs.read(CanonicalName.VehicleSpeed)

        # Energy per distance has no value while the car is stopped
        if vehicle_speed == 0:
            return Frame(inputs.timestamp, {CanonicalName.MotorEfficiency: math.nan})

        return Frame(inputs.timestamp, {CanonicalName.MotorEfficiency: motor_power / vehicle_speed})
