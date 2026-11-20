"""
Reading telemetry out of InfluxDB a window at a time. TelemetryReader keeps a cursor through the event: whether the
worker is hours behind or running live, it asks for "the points since the last fetch", so the two differ only in
how much each fetch returns.
"""
import logging
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol

from db.timeutil import utcnow

logger = logging.getLogger("sunbeam.worker.ingress")

# InfluxDB rejected the request itself (bad token, unknown org or bucket): retrying won't help
FATAL_STATUSES = {400, 401, 403, 404}


class IngressError(RuntimeError):
    """ Telemetry could not be fetched, and retrying won't (or didn't) help. """


class IngressInterrupted(RuntimeError):
    """ The worker was asked to stop while a fetch was being retried. """


@dataclass(frozen=True)
class TelemetryField:
    """ Where one signal lives in InfluxDB. """
    signal: str
    field: str
    measurement: str | None = None


Point = tuple[str, datetime, float]  # signal, time, value


class WindowQuery(Protocol):
    def __call__(self, start: datetime, stop: datetime) -> Iterable[Point]:
        """ Every point of every field with start <= time < stop. """
        ...


class InfluxWindowQuery:
    """ The WindowQuery that asks InfluxDB, with one Flux query for all the fields. """

    def __init__(
            self,
            fields: Sequence[TelemetryField],
            *,
            url: str,
            organization: str,
            bucket: str,
            token: str,
            timeout_s: float = 10.0,
    ):
        from influxdb_client.client.influxdb_client import InfluxDBClient

        self._fields = tuple(fields)
        self._bucket = bucket
        self._organization = organization
        self._client = InfluxDBClient(url=url, org=organization, token=token, timeout=int(timeout_s * 1000))
        self._signal_of = {(f.measurement, f.field): f.signal for f in self._fields}
        self._signal_of_field = {f.field: f.signal for f in self._fields}

    def _flux(self, start: datetime, stop: datetime) -> str:
        def matches(f: TelemetryField) -> str:
            condition = f'r._field == "{f.field}"'
            if f.measurement:
                condition = f'(r._measurement == "{f.measurement}" and {condition})'
            return condition

        return (
            f'from(bucket: "{self._bucket}") '
            f'|> range(start: {_flux_time(start)}, stop: {_flux_time(stop)}) '
            f'|> filter(fn: (r) => {" or ".join(matches(f) for f in self._fields)}) '
            f'|> keep(columns: ["_measurement", "_field", "_time", "_value"])'
        )

    def __call__(self, start: datetime, stop: datetime) -> Iterator[Point]:
        from data_tools.localization import TemporalLocalization

        # InfluxDB's times are off by a known amount for some dates; ask in its times, answer in true ones
        shift = TemporalLocalization.localize(start)
        records = self._client.query_api().query_stream(self._flux(start - shift, stop - shift), org=self._organization)

        for record in records or ():
            signal = self._signal_of.get((record.get_measurement(), record.get_field()))
            if signal is None:
                signal = self._signal_of_field.get(record.get_field())
            try:
                value = float(record.get_value())
            except (TypeError, ValueError):
                continue
            if signal is not None:
                yield signal, record.get_time() + shift, value


def _flux_time(dt: datetime) -> str:
    return dt.isoformat().replace("+00:00", "Z")


class TelemetryReader:
    """
    Buffers telemetry ahead of the stages that consume it. ``latest(signals, start, stop)`` gives each signal's last
    value in [start, stop); calls must move forwards in time, and each signal has one consumer (its ingress stage).

    When a call reaches past what's buffered, everything up to ``now - live_delay_s`` is fetched, at most
    ``max_chunk_s`` at a time. So a worker catching up reads minutes per query, and a live one reads only what has
    arrived since its last tick. A fetch that fails is retried until it works: the worker falls behind and then
    catches up, rather than treating the outage as missing data.
    """

    def __init__(
            self,
            signals: Iterable[str],
            query: WindowQuery,
            *,
            start: datetime,
            now: Callable[[], datetime] = utcnow,
            live_delay_s: float = 1.0,
            max_chunk_s: float = 600.0,
            outage_limit_s: float = 300.0,
            should_stop: Callable[[], bool] = lambda: False,
            sleep: Callable[[float], None] = time.sleep,
            monotonic: Callable[[], float] = time.monotonic,
    ):
        """
        :param start: Nothing before this is read
        :param live_delay_s: How far behind the wall clock to stay, for points still on their way into InfluxDB
        :param outage_limit_s: How long to keep retrying a failing fetch before giving up on the run
        """
        self._buffers: dict[str, deque[tuple[datetime, float]]] = {signal: deque() for signal in signals}
        self._query = query
        self._until = start
        self._now = now
        self._live_delay = timedelta(seconds=live_delay_s)
        self._max_chunk = timedelta(seconds=max_chunk_s)
        self._outage_limit_s = outage_limit_s
        self._should_stop = should_stop
        self._sleep = sleep
        self._monotonic = monotonic

    def latest(self, signals: Iterable[str], start: datetime, stop: datetime) -> dict[str, float | None]:
        """
        :raises IngressError: InfluxDB refused the query, or stayed unreachable for too long
        :raises IngressInterrupted: The worker was asked to stop while retrying
        """
        if stop > self._until:
            self._fetch_through(stop)

        out: dict[str, float | None] = {}
        for signal in signals:
            buffer = self._buffers[signal]
            value = None
            while buffer and buffer[0][0] < stop:
                time_, point = buffer.popleft()
                if time_ >= start:
                    value = point
            out[signal] = value
        return out

    def _fetch_through(self, stop: datetime) -> None:
        horizon = max(stop, min(self._now() - self._live_delay, self._until + self._max_chunk))
        points = self._fetch_with_retry(self._until, horizon)

        fetched: dict[str, list[tuple[datetime, float]]] = {}
        for signal, time_, value in points:
            if signal in self._buffers:
                fetched.setdefault(signal, []).append((time_, value))
        for signal, new_points in fetched.items():
            # Several series of one field (other tags) come back one after another, not merged by time
            new_points.sort(key=lambda point: point[0])
            self._buffers[signal].extend(new_points)
        self._until = horizon

    def _fetch_with_retry(self, start: datetime, stop: datetime) -> list[Point]:
        first_failure: float | None = None
        delay_s = 0.5

        while True:
            try:
                return list(self._query(start, stop))
            except Exception as exc:
                if getattr(exc, "status", None) in FATAL_STATUSES:
                    raise IngressError(f"InfluxDB refused the query for {start} to {stop}: {exc}") from exc

                now = self._monotonic()
                first_failure = now if first_failure is None else first_failure
                if now - first_failure > self._outage_limit_s:
                    raise IngressError(
                        f"InfluxDB has been failing for {self._outage_limit_s:.0f} s; last error: {exc}"
                    ) from exc
                logger.warning("InfluxDB query for %s to %s failed; retrying in %.1f s: %s", start, stop, delay_s, exc)

            if self._should_stop():
                raise IngressInterrupted("Stopped while waiting for InfluxDB.")
            self._sleep(delay_s)
            delay_s = min(delay_s * 2, 10.0)
