import argparse
import logging
import os
import signal
from typing import NoReturn

from sqlalchemy import Engine, create_engine

from config.context import INFLUX_ENV, Context
from config.events import EventConfig, load_event
from db.sunbeamdb.writer import EventBusy
from db.telemetrydb.connection_check import event_window
from orchestration.bootstrap import build_control
from orchestration.control import WorkerControl
from pipeline import Executor
from pipeline.preflight import run_preflight_checks
from pipeline.run_log import METRICS, RunLogHandler
from stage.stage_library import StageLibrary

logger = logging.getLogger("sunbeam.worker")

# Where to find everything; each flag overrides its environment variable (see config/context.py). A worker the server
# launches gets these set for it, from the connection chosen on the dashboard.
_CONNECTION_FLAGS = {
    "influx-url": INFLUX_ENV["database_url"],
    "influx-org": INFLUX_ENV["organization"],
    "influx-bucket": INFLUX_ENV["bucket"],
    "influx-token": INFLUX_ENV["token"],
    "database-url": "SUNBEAM_DATABASE_URL",
    "server-url": "SUNBEAM_SERVER_URL",
}


def _env_flag(name: str) -> bool:
    return os.environ.get(name, "false").lower() == "true"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Sunbeam pipeline executor.")
    parser.add_argument(
        "--event_name",
        default=os.environ.get("SUNBEAM_EVENT_NAME", "realtime"),
        help="Event name to run. Defaults to SUNBEAM_EVENT_NAME or 'realtime'.",
    )
    parser.add_argument(
        "--serverless",
        action="store_true",
        # A hand-run worker registers itself with the server unless this (or SUNBEAM_SERVERLESS=true) opts out
        default=_env_flag("SUNBEAM_SERVERLESS"),
        help="Run without the Sunbeam server (no registration, no heartbeats).",
    )
    parser.add_argument(
        "--reprocess",
        action="store_true",
        default=_env_flag("SUNBEAM_REPROCESS"),
        help="Start from the event's beginning, replacing its samples, instead of resuming where its last run stopped.",
    )
    for flag, env in _CONNECTION_FLAGS.items():
        parser.add_argument(f"--{flag}", default=None, help=f"Overrides ${env}.")

    return parser.parse_args()


def apply_connection_flags(args: argparse.Namespace) -> None:
    """ Context reads only the environment, so flags given on the command line become variables. """
    for flag, env in _CONNECTION_FLAGS.items():
        value = getattr(args, flag.replace("-", "_"))
        if value:
            os.environ[env] = value


def run(
        event: EventConfig, control: WorkerControl, engine: Engine, *, reprocess: bool,
        run_log: RunLogHandler | None = None,
) -> None:
    """ :param run_log: Holding what has been logged so far, for the run's log once the event is claimed """
    # First, as it needs nothing reachable: an event can name stages this code lacks (it may expect another git ref)
    try:
        StageLibrary(event.pipeline_edition).get_stages_by_names(event.stages)
    except ValueError as exc:
        _fail(control, f"This worker's code can't run {event.name!r}: {exc}")

    results = run_preflight_checks(
        engine,
        check_server=control.is_orchestrated,
        window=event_window(event.starts_at, event.ends_at),
    )
    failures = [r for r in results if not r.ok]
    if failures:
        _fail(control, "Preflight failed: " + "; ".join(f"{r.name}: {r.detail}" for r in failures))

    try:
        executor = Executor.from_event(event, engine, reprocess=reprocess, control=control, run_log=run_log)
    except EventBusy as exc:
        _fail(control, str(exc))
    except Exception as exc:
        logger.exception("Building the pipeline failed")
        _fail(control, f"Couldn't build the pipeline for {event.name!r}: {exc}")

    # `docker stop` and Ctrl-C end the run like a stop from the server does: at a tick, with a checkpoint, and with
    # everything queued written
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda received, frame: _stop_on_signal(control, received))

    executor.run()


def _stop_on_signal(control: WorkerControl, signum: int) -> None:
    logger.info("Received %s; stopping.", signal.Signals(signum).name)
    control.request_stop()


def _fail(control: WorkerControl, message: str) -> NoReturn:
    """ Report the failure to the server (if there is one) and exit. """
    logger.error(message)
    control.complete(success=False, message=message)
    raise SystemExit(1)


def main() -> None:
    # A worker the server launched is always orchestrated
    launched_by_server = "SUNBEAM_WORKER_RUN_ID" in os.environ

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    # The output shows INFO and above, and the timing and progress lines (METRICS) only for a worker started by hand:
    # one the server launched has them on the dashboard
    shown = logging.INFO if launched_by_server else METRICS
    for handler in logging.getLogger().handlers:
        handler.addFilter(lambda record: record.levelno >= shown)

    # The run's log has everything sunbeam logs, DEBUG included (see RunLogHandler), and from the start, so it has
    # the startup and preflight too (written once the event is claimed)
    run_log = RunLogHandler()
    sunbeam_logger = logging.getLogger("sunbeam")
    sunbeam_logger.setLevel(logging.DEBUG)
    sunbeam_logger.addHandler(run_log)

    args = parse_args()
    apply_connection_flags(args)

    serverless = args.serverless and not launched_by_server

    logger.info(
        "Resolved worker configuration: %s",
        {
            "launched_by_server": launched_by_server,
            "is_serverless": serverless,
            "worker_run_id": os.environ.get("SUNBEAM_WORKER_RUN_ID"),
            "event_name": args.event_name,
            "reprocess": args.reprocess,
            **Context().describe(),
        },
    )

    # pool_pre_ping: after the database restarts, a pooled connection is replaced rather than failing a write
    engine = create_engine(Context().sunbeam_db.build_url(), echo=False, pool_pre_ping=True)
    try:
        event = load_event(engine, args.event_name)
        control = build_control(serverless, event, reprocess=args.reprocess)
        run(event, control, engine, reprocess=args.reprocess, run_log=run_log)
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
