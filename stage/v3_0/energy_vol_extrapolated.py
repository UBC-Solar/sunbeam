import tomllib
from pathlib import Path

from data_tools.localization import CanonicalName
from scipy.interpolate import CubicSpline

from stage.context import StageContext
from stage.stage import Stage
from stage.trigger import Every
from state.frame import Frame, FrameView


class EnergyVOLExtrapolated(Stage):
    stage_name = "EnergyVOLExtrapolated"
    inputs = [CanonicalName.MinimumModuleVoltage]
    outputs = [CanonicalName.EnergyVOLExtrapolated]
    trigger = Every(hz=10)

    def __init__(self, context: StageContext | None = None):
        super().__init__(context)

        config_path = Path(__file__).parent / "energy" / "battery_configuration.toml"
        with open(config_path, "rb") as f:
            config = tomllib.load(f)

        voltage_wh_lookup = config["voltage_wh_lookup"]
        self.voltage_to_energy = CubicSpline(voltage_wh_lookup[0], voltage_wh_lookup[1])
        self.cells_in_module = config["cells_in_module"]
        self.modules_in_pack = config["modules_in_pack"]

    def run(self, inputs: FrameView) -> Frame:
        min_voltage = inputs.read(CanonicalName.MinimumModuleVoltage)

        energy_per_cell = float(self.voltage_to_energy(min_voltage))

        return Frame(inputs.timestamp, {CanonicalName.EnergyVOLExtrapolated: energy_per_cell * self.cells_in_module * self.modules_in_pack})
