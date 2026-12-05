import math
import tomllib
from pathlib import Path

import numpy as np
from data_tools.localization import CanonicalName

from stage.context import StageContext
from stage.stage import Stage
from stage.trigger import Every
from state.frame import Frame, FrameView


COORDINATES_DIR = Path(__file__).parent / "localization"


class LatitudeLongitude(Stage):
    stage_name = "LatitudeLongitude"
    inputs = [CanonicalName.LatitudeRaw, CanonicalName.LongitudeRaw]
    outputs = [CanonicalName.LatitudeFiltered, CanonicalName.LongitudeFiltered]
    trigger = Every(hz=3)

    def __init__(self, context: StageContext | None = None):
        super().__init__(context)

        # Without a track for the event, every position is in bounds
        self.min_lat: float | None = None
        self.max_lat: float | None = None
        self.min_lon: float | None = None
        self.max_lon: float | None = None

        event_name = self.context.event_name
        if event_name is None:
            return

        coords_path = COORDINATES_DIR / event_name / "coords.toml"
        if not coords_path.exists():
            return

        with open(coords_path, "rb") as f:
            data = tomllib.load(f)

        # abs because telemetry GPS data removes the sign for lat/lon. we remove sign off track coords to match
        coords = np.abs(np.array(data["coordinates"]))

        # create a box with 0.01deg lat/lon padding around track
        # 1deg is ~100km (pi/180 * earth radius)
        padding = 0.01  # ~1km
        self.min_lat = float(np.min(coords[:, 0]) - padding)
        self.max_lat = float(np.max(coords[:, 0]) + padding)
        self.min_lon = float(np.min(coords[:, 1]) - padding)
        self.max_lon = float(np.max(coords[:, 1]) + padding)

    def run(self, inputs: FrameView) -> Frame:
        latitude = inputs.read(CanonicalName.LatitudeRaw)
        longitude = inputs.read(CanonicalName.LongitudeRaw)

        # A position off the track has no filtered value. NaN fails every comparison, so a missing one has none either.
        if not self.in_bounds(latitude, longitude):
            return Frame(inputs.timestamp, {CanonicalName.LatitudeFiltered: math.nan, CanonicalName.LongitudeFiltered: math.nan})

        return Frame(inputs.timestamp, {CanonicalName.LatitudeFiltered: latitude, CanonicalName.LongitudeFiltered: longitude})

    def in_bounds(self, lat: float, lon: float) -> bool:
        if (
            self.min_lat is None
            or self.max_lat is None
            or self.min_lon is None
            or self.max_lon is None
        ):
            return True

        return (
            self.min_lat <= lat <= self.max_lat and
            self.min_lon <= lon <= self.max_lon
        )
