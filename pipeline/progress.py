import time
from collections.abc import Callable
from datetime import datetime

from db.timeutil import utcnow


class RunProgress:
    """
    How far a run has got through its event, how fast it's going, and whether it has caught up with the wall clock.
    Fed after every scheduler tick; cheap enough to update that often, with the derived figures only computed on
    read.
    """

    def __init__(
            self,
            start: datetime,
            end: datetime | None,
            *,
            resumed_from: datetime | None = None,
            monotonic: Callable[[], float] = time.monotonic,
            now: Callable[[], datetime] = utcnow,
    ):
        """
        :param start: Where the event's processing starts
        :param end: Where it ends; None for an event with no end, which has no fraction or ETA
        :param resumed_from: Where this run picked up, if not at the start
        """
        self.start = start
        self.end = end
        self.began_at = resumed_from or start
        self.current = self.began_at
        self.live = False
        self.behind_s = 0.0
        self._monotonic = monotonic
        self._now = now
        self._wall_start = monotonic()

    def update(self, timestamp: datetime, *, live: bool = False, behind_s: float = 0.0) -> None:
        """ :param behind_s: How far behind the wall clock the run is """
        self.current = max(timestamp, self.start) if self.end is None else min(max(timestamp, self.start), self.end)
        self.live = live
        # Behind whichever comes first, now or the event's end: an event from last year isn't a year behind
        if self.end is not None:
            behind_s = min(behind_s, (self.end - self.current).total_seconds())
        self.behind_s = max(behind_s, 0.0)

    @property
    def total_s(self) -> float | None:
        return (self.end - self.start).total_seconds() if self.end is not None else None

    @property
    def processed_s(self) -> float:
        return (self.current - self.start).total_seconds()

    @property
    def fraction(self) -> float | None:
        total_s = self.total_s
        if total_s is None:
            return None
        return self.processed_s / total_s if total_s > 0 else 1.0

    @property
    def elapsed_s(self) -> float:
        return self._monotonic() - self._wall_start

    @property
    def lag_s(self) -> float:
        """ How old the newest processed data is: the wall clock less the event time reached. Live, it's about
        Ingress.live_delay_s. """
        return (self._now() - self.current).total_seconds()

    @property
    def speed(self) -> float | None:
        """ Seconds of the event processed per wall-clock second by this run: 1 when live, far more catching up. """
        elapsed_s = self.elapsed_s
        done_s = (self.current - self.began_at).total_seconds()
        return done_s / elapsed_s if elapsed_s > 0 and done_s > 0 else None

    @property
    def eta_s(self) -> float | None:
        """ Wall-clock seconds until the event's end, or (with no end) until the run has caught up. """
        speed = self.speed
        if not speed:
            return None
        if self.total_s is not None:
            return (self.total_s - self.processed_s) / speed
        return self.behind_s / (speed - 1) if speed > 1 else None

    @property
    def clock(self) -> str:
        """ ``17:41:06 / 21:53:49 UTC``, with dates when the window spans more than one day. """
        if self.end is None:
            return f"{self.current:%Y-%m-%d %H:%M:%S} UTC"
        time_format = "%H:%M:%S" if self.start.date() == self.end.date() else "%Y-%m-%d %H:%M:%S"
        return f"{self.current.strftime(time_format)} / {self.end.strftime(time_format)} UTC"

    def describe(self) -> str:
        """ One line for a status message or a log. """
        if self.live:
            return f"Live at {self.clock}"
        fraction = f"{100 * self.fraction:.1f}% " if self.fraction is not None else ""
        return f"Catching up: {fraction}{self.clock}, {format_speed(self.speed)} realtime, eta {format_duration(self.eta_s)}"

    def snapshot(self) -> dict:
        """ The progress as a JSON-ready dict, the ``progress`` field of a worker's metrics report. """
        return {
            "start": self.start.isoformat(),
            "end": self.end.isoformat() if self.end is not None else None,
            "current": self.current.isoformat(),
            "live": self.live,
            "behind_s": self.behind_s,
            "fraction": self.fraction,
            "processed_s": self.processed_s,
            "total_s": self.total_s,
            "elapsed_s": self.elapsed_s,
            "lag_s": self.lag_s,
            "speed": self.speed,
            "eta_s": self.eta_s,
        }


def format_duration(seconds: float | None) -> str:
    """ ``1h 02m``, ``3m 12s`` or ``45s``; ``--`` while unknown. """
    if seconds is None:
        return "--"

    seconds = int(round(seconds))
    hours, remainder = divmod(seconds, 3600)
    minutes, seconds = divmod(remainder, 60)

    if hours:
        return f"{hours}h {minutes:02d}m"
    if minutes:
        return f"{minutes}m {seconds:02d}s"
    return f"{seconds}s"


def format_speed(speed: float | None) -> str:
    """ ``×830`` realtime; ``×--`` while unknown. """
    return f"×{speed:,.0f}" if speed is not None else "×--"
