from data_tools.localization import CanonicalName

from stage.stage import Stage
from stage.trigger import Every
from state.frame import Frame, FrameView


class Array(Stage):
    stage_name = "Array"
    inputs = [
        CanonicalName.MPPTInputVoltageA,
        CanonicalName.MPPTInputCurrentA,
        CanonicalName.MPPTInputVoltageB,
        CanonicalName.MPPTInputCurrentB,
    ]
    outputs = [CanonicalName.ArrayPower]
    trigger = Every(hz=4)

    def run(self, inputs: FrameView) -> Frame:
        v_a = inputs.read(CanonicalName.MPPTInputVoltageA)
        i_a = inputs.read(CanonicalName.MPPTInputCurrentA)
        v_b = inputs.read(CanonicalName.MPPTInputVoltageB)
        i_b = inputs.read(CanonicalName.MPPTInputCurrentB)

        return Frame(inputs.timestamp, {CanonicalName.ArrayPower: (v_a * i_a) + (v_b * i_b)})
