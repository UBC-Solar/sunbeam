import math

from data_tools.localization import CanonicalName

from stage.memory import Memory
from stage.stage import Stage
from stage.trigger import Every
from state.frame import Frame, FrameView


class EnergyFromIntegratedPower(Stage):
    stage_name = "EnergyFromIntegratedPower"
    inputs = [CanonicalName.IntegratedPackPower, CanonicalName.EnergyVOLExtrapolated]
    outputs = [CanonicalName.EnergyFromIntegratedPower]
    trigger = Every(hz=5)

    # The energy extrapolated from voltage the first time it had a value, which the integrated power is then
    # subtracted from
    memory = Memory(initial_energy=None)

    def run(self, inputs: FrameView) -> Frame:
        ipp = inputs.read(CanonicalName.IntegratedPackPower)
        eve = inputs.read(CanonicalName.EnergyVOLExtrapolated)

        if self.memory.initial_energy is None:
            if math.isnan(eve):
                return Frame(inputs.timestamp, {CanonicalName.EnergyFromIntegratedPower: math.nan})

            self.memory.initial_energy = eve

        # A NaN ipp gives NaN, which is right: no value this tick
        return Frame(inputs.timestamp, {CanonicalName.EnergyFromIntegratedPower: self.memory.initial_energy - ipp})
