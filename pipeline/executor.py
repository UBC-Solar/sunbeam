import logging
import time
from collections.abc import Callable
from datetime import datetime

from rich.console import Console
from sqlalchemy import Engine

from config.events import EventConfig
from db.sunbeamdb.queued_writer import QueuedEventWriter
from db.sunbeamdb.writer import EventWriter
from db.telemetrydb.reader import IngressInterrupted
from db.timeutil import utcnow
from orchestration.control import ServerlessWorkerControl, WorkerControl
from pipeline.checkpoint import CheckpointState
from pipeline.output import MetricsReporter, OutputManager
from pipeline.pipeline_generator import PipelinePlan
from pipeline.progress import RunProgress
from pipeline.protocols import Checkpoint, FrameWriter
from pipeline.run_log import RunLogHandler
from pipeline.scheduler import Scheduler, first_whole_second
from pipeline.timing import TimingStats
from state.state import State

logger = logging.getLogger("sunbeam.worker")


# How often a run saves a checkpoint (wall-clock). A resumed run redoes at most this much work, which it does
# far faster than realtime.
CHECKPOINT_INTERVAL_S = 10.0


class LiveFlag:
    """ Whether the run has caught up with the wall clock; stages are built before the scheduler that knows. """

    def __init__(self) -> None:
        self.scheduler: Scheduler | None = None

    def __call__(self) -> bool:
        return self.scheduler is not None and self.scheduler.live


class Executor:
    """
    Runs an event's pipelines from where its last run stopped (or its start) towards its end: as fast as it can
    through whatever is already in the past, then in step with the wall clock. Saves a checkpoint every few seconds
    so the next run can do the same.
    """

    def __init__(
            self,
            plan: PipelinePlan,
            writer: FrameWriter,
            control: WorkerControl | None = None,
            *,
            start: datetime,
            end: datetime | None = None,
            pipeline_edition: str = "",
            resume_from: tuple[datetime, dict, bool] | None = None,
            checkpoint_interval_s: float = CHECKPOINT_INTERVAL_S,
            output_manager: OutputManager | None = None,
            now: Callable[[], datetime] = utcnow,
            monotonic_ns: Callable[[], int] = time.monotonic_ns,
            sleep: Callable[[float], None] = time.sleep,
            interactive: bool | None = None,
            live_flag: LiveFlag | None = None,
            run_log: RunLogHandler | None = None,
    ):
        """
        :param start: The event's start; ticks are laid out from the first whole second at or after it
        :param end: The event's end, where the run completes; None to run until stopped
        :param resume_from: The event's checkpoint, as (watermark, state, complete): the run carries on after it
        :param output_manager: Replaces the display and server reporting chosen by _make_output_manager (for tests)
        :param interactive: Whether output goes to a terminal that can be redrawn in place; detected if None
        :param run_log: The handler already holding what the worker logged before it had an event to write to (see
            sunbeam.py); None for one of its own
        """
        self._control = control or ServerlessWorkerControl()
        self._writer = writer
        self._plan = plan
        self._anchor = first_whole_second(start)
        self._end = end
        self._resume_from = resume_from
        self._checkpoint_interval_s = checkpoint_interval_s
        self._output_manager = output_manager
        self._interactive = Console().is_terminal if interactive is None else interactive
        self._now = now
        self._monotonic_ns = monotonic_ns
        self._sleep = sleep
        self._live_flag = live_flag or LiveFlag()
        self._run_log = run_log
        self._state = State()
        self._checkpoint_state = CheckpointState(pipeline_edition, plan, self._state)
        self._scheduler: Scheduler | None = None
        self._last_checkpoint_ns = monotonic_ns()

        logger.info(
            "Executor got %d pipeline(s): %s",
            len(plan.pipelines), {pipeline.name: pipeline.stage_names for pipeline in plan.pipelines},
        )

        self._timing = TimingStats({pipeline.name: pipeline for pipeline in plan.pipelines})

    @classmethod
    def from_event(
            cls,
            event: EventConfig,
            engine: Engine,
            reprocess: bool = False,
            control: WorkerControl | None = None,
            *,
            query=None,
            **overrides,
    ) -> "Executor":
        """
        An executor for one event, writing to the Sunbeam database. Claims the event (so no other worker can write
        it), finds where its last run left off from the event's checkpoint, and builds its plan to start reading
        telemetry there. Writes go through a QueuedEventWriter, so the run doesn't wait on the database. If building
        the plan fails, the event is released again.

        :param event: The event's configuration (its database row)
        :param engine: The Sunbeam database
        :param reprocess: Start from the event's beginning, replacing its samples, rather than resuming
        :param control: How the worker hears from and reports to the server; defaults to running without one
        :param query: Replaces the InfluxDB query, for tests
        :param overrides: Passed to the constructor (clocks, output manager, checkpoint interval), for tests
        :raises EventBusy: Another worker is writing the event
        :raises ValueError: The event doesn't exist, or its stages don't make a valid plan
        """
        control = control or ServerlessWorkerControl()

        # Claims the event; nothing of the event's changes until the first write
        event_writer = EventWriter(
            event.name, engine, reprocess=reprocess, worker_run_id=getattr(control, "worker_run_id", None),
        )
        try:
            resume_from = event_writer.resume_from
            live_flag = LiveFlag()
            plan = PipelinePlan.for_event(
                event,
                read_from=(resume_from[0] if resume_from else first_whole_second(event.starts_at)),
                is_live=live_flag,
                should_stop=control.should_stop,
                query=query,
                now=overrides.get("now"),
            )
        except BaseException:
            event_writer.close()
            raise

        return cls(
            plan, QueuedEventWriter(event_writer), control,
            start=event.starts_at, end=event.ends_at, pipeline_edition=event.pipeline_edition,
            resume_from=resume_from, live_flag=live_flag, **overrides,
        )

    def run(self) -> None:
        """ Run until the event's end, a stop request, or a failure; then report which. """
        logger.info("Starting worker control.")
        self._control.start()

        log_handler = self._run_log or RunLogHandler()
        sunbeam_logger = logging.getLogger("sunbeam")
        if log_handler not in sunbeam_logger.handlers:
            sunbeam_logger.addHandler(log_handler)
        log_handler.attach(self._writer.write_log)

        error: Exception | None = None
        finished = False
        try:
            try:
                finished = self._run()
            except IngressInterrupted:
                pass
            # Everything up to the watermark is done, so the next run can start right after it
            self._save_checkpoint(complete=finished and self._end is not None)
        except Exception as exc:
            logger.exception("Run failed")
            error = exc

        # Nothing more is written to the run's log once the writer is closing
        log_handler.detach()

        # Only report once everything is written, so a run is never shown as completed before its data is
        try:
            self._control.set_message("Waiting for database writes to finish")
            self._writer.close()
        except Exception as exc:
            if error is None:
                error = exc
            else:
                logger.exception("Database writer also failed")
        finally:
            sunbeam_logger.removeHandler(log_handler)

        self._report_outcome(error, finished)
        self._control.stop()

        if error is not None:
            raise error

    @property
    def _watermark(self) -> datetime | None:
        if self._scheduler is not None and self._scheduler.watermark is not None:
            return self._scheduler.watermark
        return self._resume_from[0] if self._resume_from else None

    def _report_outcome(self, error: Exception | None, finished: bool) -> None:
        reached = f"{self._watermark:%Y-%m-%d %H:%M:%S} UTC" if self._watermark else "its start"

        if error is not None:
            success, message = False, f"Worker failed: {error}"
        elif not finished:
            success, message = False, f"Worker stopped at {reached}; the next run resumes from there."
        elif self._scheduler is None:
            success, message = True, f"Event was already processed through {reached}; reprocess to do it again."
        else:
            success, message = True, f"Event processed through {reached}."

        # A requested stop isn't an error: it's how every run of an event with no end finishes
        (logger.error if error is not None else logger.info)(message)
        self._control.complete(success=success, message=message)

    def _save_checkpoint(self, *, complete: bool = False) -> None:
        if self._scheduler is None:
            return
        watermark = self._watermark or self._anchor
        state = self._checkpoint_state.snapshot()
        self._writer.write_checkpoint(Checkpoint(watermark=watermark, state=state, complete=complete))
        self._last_checkpoint_ns = self._monotonic_ns()

    def _make_output_manager(self, progress: RunProgress) -> OutputManager:
        """ Server reports always (ServerlessWorkerControl drops them). In a terminal, the live timing table;
        otherwise log lines. """
        if self._output_manager is not None:
            return self._output_manager

        return MetricsReporter(
            self._timing, self._control,
            report_interval_s=1.0,
            log_interval_s=None if self._interactive else 5.0,
            table=self._interactive,
            writer_stats=getattr(self._writer, "stats", None),
            progress=progress,
            health=self._health,
        )

    def _health(self) -> list[dict]:
        """ Every stage's current health issues (see Stage.health), for the dashboard's health badge. """
        return [
            {"stage": stage.stage_name, "subject": issue.subject, "problem": issue.problem,
             "since": issue.since.isoformat() if issue.since else None}
            for stage in self._plan.stages
            for issue in stage.health()
        ]

    def _run(self) -> bool:
        """ :return bool: True if the event's end was reached, False if the run was stopped first """
        watermark = None
        if self._resume_from is not None:
            watermark, saved, complete = self._resume_from
            if complete and (self._end is None or watermark >= self._end):
                return True

            self._checkpoint_state.restore(saved)
            logger.info("Resuming from the checkpoint at %s.", watermark)

        scheduler = self._scheduler = self._live_flag.scheduler = Scheduler(
            self._plan.pipelines, observer=self._timing,
            anchor=self._anchor, after=watermark, end=self._end, live_delay_s=self._plan.live_delay_s,
            now=self._now, sleep=self._sleep, monotonic_ns=self._monotonic_ns,
        )

        if self._plan.startup is not None:
            for frame in self._plan.startup.run(self._state, watermark or self._anchor):
                self._writer.write_frame(frame)

        progress = RunProgress(self._anchor, self._end, resumed_from=watermark, now=self._now)
        checkpoint_interval_ns = int(self._checkpoint_interval_s * 1_000_000_000)

        with self._make_output_manager(progress) as output:

            def on_tick(timestamp: datetime) -> None:
                progress.update(timestamp, live=scheduler.live, behind_s=scheduler.behind_s())
                output.on_tick(timestamp)
                if self._monotonic_ns() - self._last_checkpoint_ns >= checkpoint_interval_ns:
                    self._save_checkpoint()

            started = time.monotonic()
            logger.info("Starting at %s, %s.", scheduler.next_timestamp, f"to {self._end}" if self._end else "with no end")
            finished = scheduler.run(
                self._state,
                on_tick=on_tick,
                on_output=lambda pipeline, frame, timestamp: self._writer.write_frame(frame),
                should_stop=self._control.should_stop,
            )
            logger.info("%s after %.1f s.", "Reached the event's end" if finished else "Stopped", time.monotonic() - started)
            return finished
