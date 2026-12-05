from data_tools.localization import CanonicalName

from stage.stage import Stage
from stage.trigger import Every
from state.frame import Frame, FrameView


class MotorPower(Stage):
    stage_name = "MotorPower"
    inputs = [CanonicalName.PackVoltage, CanonicalName.MotorCurrent, CanonicalName.MotorCurrentDirection]
    outputs = [CanonicalName.MotorPower]
    trigger = Every(hz=5)

    def run(self, inputs: FrameView) -> Frame:
        motor_voltage = inputs.read(CanonicalName.PackVoltage)
        motor_current = inputs.read(CanonicalName.MotorCurrent)
        motor_current_direction = inputs.read(CanonicalName.MotorCurrentDirection)

        # motor_current_direction is 1 if negative (regen) and 0 if positive (driving)
        # the linear function -2x + 1 maps 1 to -1 and 0 to 1,
        # resulting in a number that represents the sign/direction of the current
        motor_current_sign = motor_current_direction * -2 + 1

        return Frame(inputs.timestamp, {CanonicalName.MotorPower: motor_voltage * motor_current * motor_current_sign})
