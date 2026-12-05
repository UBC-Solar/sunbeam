import math
from collections.abc import Sequence
from datetime import timedelta
from typing import ClassVar

from data_tools.localization import CanonicalName

from db.telemetrydb.reader import TelemetryReader
from stage.context import StageContext
from stage.memory import Memory
from stage.stage import HealthIssue, Source
from stage.trigger import Every
from state.frame import Frame, FrameView


class Ingress(Source):
    """
    Brings a group of same-rate telemetry signals in from InfluxDB. Each tick takes every signal's latest point from
    the period just ended (for 10 Hz, the previous 0.1 s) and gives it the tick's timestamp.

    A signal with no point in that period is NaN for that tick. Ingress doesn't hold values or guess: the stages
    reading a signal decide what a missing value means for them (see docs/STAGES.md).
    """
    # A signal without data for longer than this is a health issue (see health) and is logged, once per gap.
    # Shorter gaps are normal: points don't arrive exactly on the signal's period.
    report_gap_s: ClassVar[float] = 10.0

    # How far behind the wall clock a live worker runs, to let points reach InfluxDB before their period is read
    live_delay_s: ClassVar[float] = 1.0

    # Per signal without data: when its gap started, and whether the gap has been reported yet. Kept in memory so
    # a resumed worker reports a gap that began before it started.
    memory = Memory(missing_since={}, reported=[])

    def __init__(
            self,
            context: StageContext | None = None,
            *,
            output_signals: Sequence[CanonicalName],
            frequency: float,
            reader: TelemetryReader,
    ) -> None:
        super().__init__(context, name=f"Ingress_{frequency:g}Hz", outputs=output_signals, trigger=Every(hz=frequency))
        self._reader = reader
        self._period = timedelta(seconds=1.0 / frequency)
        self._report_gap = timedelta(seconds=self.report_gap_s)

    def health(self) -> list[HealthIssue]:
        """ A signal that has gone without data for longer than report_gap_s, until it has data again. """
        return [HealthIssue(str(signal), "No data", self.memory.missing_since.get(signal)) for signal in self.memory.reported]

    def run(self, inputs: FrameView) -> Frame:
        now = inputs.timestamp
        values = self._reader.latest(self.outputs, now - self._period, now)

        missing_since = self.memory.missing_since
        reported = self.memory.reported
        outputs: dict[CanonicalName, float] = {}

        # Signals whose gap was reported, and has ended, by its length in whole seconds; signals whose gap has just
        # become long enough to report, by when it began. Logged a line each, rather than a line per signal.
        recovered: dict[int, list[str]] = {}
        newly_missing: dict[str, list[str]] = {}

        for signal in self.outputs:
            value = values[signal]
            if value is not None:
                outputs[signal] = value
                since = missing_since.pop(signal, None)
                if signal in reported:
                    reported.remove(signal)
                    recovered.setdefault(round((now - self._period - since).total_seconds()), []).append(signal)
                continue

            outputs[signal] = math.nan
            since = missing_since.setdefault(signal, now - self._period)
            if signal not in reported and now - since > self._report_gap:
                reported.append(signal)
                newly_missing.setdefault(f"{since:%H:%M:%S.%f}"[:-3], []).append(signal)

        for seconds, signals in recovered.items():
            self.context.log.info("Data again for %s, after %d s without.", ", ".join(signals), seconds)

        # Live, it's the telemetry source that has stopped delivering, which someone should look at
        log = self.context.log.warning if self.context.live else self.context.log.info
        for since_text, signals in newly_missing.items():
            log("No data for %s since %s.", ", ".join(signals), since_text)

        return Frame(now, outputs)
