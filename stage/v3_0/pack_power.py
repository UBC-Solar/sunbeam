from data_tools.localization import CanonicalName

from stage.stage import Stage
from stage.trigger import Every
from state.frame import Frame, FrameView


class PackPower(Stage):
    stage_name = "PackPower"
    inputs = [CanonicalName.PackVoltage, CanonicalName.PackCurrent]
    outputs = [CanonicalName.PackPower]
    trigger = Every(hz=5)

    def run(self, inputs: FrameView) -> Frame:
        pack_voltage = inputs.read(CanonicalName.PackVoltage)
        pack_current = inputs.read(CanonicalName.PackCurrent)

        return Frame(inputs.timestamp, {CanonicalName.PackPower: pack_voltage * pack_current})
