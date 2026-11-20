import math

from data_tools.localization import CanonicalName

from stage.memory import Memory
from stage.stage import Stage
from stage.trigger import Every
from state.frame import Frame, FrameView


SECONDS_PER_HOUR = 3600

# Ticks without pack power shorter than this are bridged: the next power is taken to have held since the last one.
# Telemetry points don't land exactly on the period, so single missing ticks are routine. Over a longer gap there's
# nothing to integrate, and the total carries on from where it was.
MAX_BRIDGED_GAP_S = 2.0
HZ = 5


class IntegratedPackPower(Stage):
    stage_name = "IntegratedPackPower"
    inputs = [CanonicalName.PackPower]
    outputs = [CanonicalName.IntegratedPackPower]
    trigger = Every(hz=HZ)

    # The energy so far, and when pack power last had a value
    memory = Memory(total_energy=0.0, last_timestamp=None)

    def run(self, inputs: FrameView) -> Frame:
        pack_power = inputs.read(CanonicalName.PackPower)

        # Without power the total still stands: it's the energy integrated so far
        if math.isnan(pack_power):
            return Frame(inputs.timestamp, {CanonicalName.IntegratedPackPower: self.memory.total_energy})

        dt = 1 / HZ  # the first tick, or the first after a long gap: one period's worth
        if self.memory.last_timestamp is not None:
            since_last = (inputs.timestamp - self.memory.last_timestamp).total_seconds()
            if since_last <= MAX_BRIDGED_GAP_S:
                dt = since_last

        self.memory.total_energy += pack_power * dt / SECONDS_PER_HOUR
        self.memory.last_timestamp = inputs.timestamp

        return Frame(inputs.timestamp, {CanonicalName.IntegratedPackPower: self.memory.total_energy})
