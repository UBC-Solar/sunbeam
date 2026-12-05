import logging
import math
import time
from collections.abc import Callable
from datetime import datetime
from typing import Protocol, Self

from rich.console import Console, Group
from rich.live import Live
from rich.panel import Panel
from rich.table import Table

from pipeline.progress import RunProgress
from pipeline.run_log import METRICS
from pipeline.timing import TimingStats

logger = logging.getLogger("sunbeam.worker")


class OutputManager(Protocol):
    """ Displays scheduler progress. Used as a context manager, with ``on_tick`` called after every scheduled run. """
    def __enter__(self) -> Self: ...
    def __exit__(self, exc_type, exc, tb) -> bool | None: ...
    def on_tick(self, timestamp: datetime) -> None: ...


class MetricsReporter:
    """
    Every ``report_interval_s``, takes one metrics snapshot (timing, writer queue, and the run's progress) and
    hands it to each sink:

    - the server, via ``control.report_metrics`` and the worker's status message (no-ops for a serverless worker)
    - a log line every ``log_interval_s`` (None for no logging), which Docker captures regardless of TTY
    - with ``table=True``, a live timing table, which needs a real terminal to redraw in place

    It is the only thing that reads (and so resets) the TimingStats.
    """

    def __init__(
            self,
            timing: TimingStats,
            control,
            *,
            report_interval_s: float = 5.0,
            log_interval_s: float | None = 5.0,
            table: bool = False,
            writer_stats: Callable[[], dict] | None = None,
            progress: RunProgress | None = None,
            health: Callable[[], list[dict]] | None = None,
            monotonic: Callable[[], float] = time.monotonic,
    ):
        self._timing = timing
        self._control = control
        self._report_interval_s = report_interval_s
        self._log_interval_s = log_interval_s
        self._writer_stats = writer_stats
        self._progress = progress
        self._health = health
        self._monotonic = monotonic
        self._last_report = monotonic()
        self._last_log = -math.inf
        self._live = Live(console=Console(), refresh_per_second=4) if table else None

    def __enter__(self):
        if self._live is not None:
            self._live.__enter__()
        return self

    def __exit__(self, exc_type, exc, tb):
        if self._live is not None:
            if exc_type is None:
                # Show whatever accumulated since the last report, so the final table isn't lost
                self._live.update(render_metrics_table(self._snapshot()))
            self._live.__exit__(exc_type, exc, tb)
        return False

    def on_tick(self, timestamp: datetime):
        now = self._monotonic()
        if now - self._last_report < self._report_interval_s:
            return
        self._last_report = now

        payload = self._snapshot()
        self._control.report_metrics(payload)
        if self._progress is not None:
            self._control.set_message(self._progress.describe())

        if self._live is not None:
            self._live.update(render_metrics_table(payload))

        if self._log_interval_s is not None and now - self._last_log >= self._log_interval_s:
            self._last_log = now
            self._log(payload)

    def _snapshot(self) -> dict:
        payload = self._timing.metrics_payload_and_reset()
        if self._writer_stats is not None:
            payload["writer_queue"] = self._writer_stats()
        if self._progress is not None:
            payload["progress"] = self._progress.snapshot()
            payload["progress_text"] = self._progress.describe()
        if self._health is not None:
            payload["health"] = self._health()
        return payload

    def _log(self, payload: dict) -> None:
        if self._progress is not None:
            logger.log(METRICS, self._progress.describe())

        pipeline_summary = ", ".join(f"{p['name']}={p['avg_ms']:.2f}ms/tick" for p in payload["pipelines"])

        queue_summary = ""
        if "writer_queue" in payload:
            wq = payload["writer_queue"]
            queue_summary = (
                f" queue={wq['queue_depth']}/{wq['queue_capacity']}"
                f" (hwm {wq['queue_high_water']})"
                f" flush_avg={wq['avg_flush_ms']:.2f}ms"
            )

        logger.log(
            METRICS,
            "timing idle=%.1f%% busy=%.1f%% writer=%.2fms%s %s",
            payload["idle_pct"],
            payload["busy_pct"],
            payload["writer_ms"],
            queue_summary,
            pipeline_summary,
        )


def render_metrics_table(payload: dict) -> Group:
    """ A metrics payload (see TimingStats.metrics_payload_and_reset) as a Rich table. """
    summary = Panel(
        f"[green]Idle[/green]: {payload['idle_pct']:6.2f}%    "
        f"[yellow]Busy[/yellow]: {payload['busy_pct']:6.2f}%    "
        f"[cyan]Writer[/cyan]: {payload['writer_ms']:.2f} ms"
        + (f"\n{payload['progress_text']}" if payload.get("progress_text") else ""),
        title="Scheduler usage",
    )

    table = Table(title="Pipeline / Stage timing")
    for column in ("Type", "Name"):
        table.add_column(column)
    for column in ("Total", "Avg", "Max", "Late Now", "Late Max"):
        table.add_column(column, justify="right")

    for pipeline in payload["pipelines"]:
        table.add_row(
            "[bold cyan]pipeline[/bold cyan]",
            f"[bold]{pipeline['name']}[/bold]",
            f"{pipeline['total_ms']:.2f} ms",
            f"{pipeline['avg_ms']:.3f} ms/tick",
            f"{pipeline['max_ms']:.3f} ms",
            f"{pipeline['late_now_ms']:.3f} ms",
            f"{pipeline['late_max_ms']:.3f} ms",
        )
        for stage in pipeline["stages"]:
            table.add_row(
                "[dim]stage[/dim]",
                f"[dim]  ↳ {stage['name']}[/dim]",
                f"[dim]{stage['total_ms']:.2f} ms[/dim]",
                f"[dim]{stage['avg_ms']:.3f} ms/call[/dim]",
                f"[dim]{stage['max_ms']:.3f} ms[/dim]",
                "",
                "",
            )

    return Group(summary, table)
