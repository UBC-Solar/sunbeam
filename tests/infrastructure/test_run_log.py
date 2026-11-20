import logging
from datetime import datetime, timezone

from pipeline.run_log import METRICS, RunLogHandler
from stage.context import StageContext


def make_logger(handler, name="sunbeam.test.run_log"):
    log = logging.getLogger(name)
    log.handlers = [handler]
    log.setLevel(logging.DEBUG)
    log.propagate = False
    return log


def test_entries_are_held_until_there_is_somewhere_to_write_them():
    handler = RunLogHandler()
    log = make_logger(handler)
    log.info("preflight ok")

    kept = []
    handler.attach(kept.append)
    log.warning("later")

    assert [(entry.level, entry.message) for entry in kept] == [("INFO", "preflight ok"), ("WARNING", "later")]


def test_everything_but_the_timing_lines_is_kept_debug_included():
    kept = []
    log = make_logger(RunLogHandler(kept.append))
    log.info("Resuming from the checkpoint")
    log.log(METRICS, "timing idle=0.0%%")
    log.debug("a stage developer's detail")

    assert [(entry.level, entry.message) for entry in kept] == [
        ("INFO", "Resuming from the checkpoint"), ("DEBUG", "a stage developer's detail"),
    ]


def test_a_stages_entries_carry_its_name_and_event_time():
    kept = []
    handler = RunLogHandler(kept.append)
    context = StageContext()
    context.bind("PackPower")
    context.now = datetime(2024, 7, 16, 15, tzinfo=timezone.utc)
    stage_logger = logging.getLogger("sunbeam.stage.PackPower")
    stage_logger.addHandler(handler)
    stage_logger.setLevel(logging.INFO)
    try:
        context.log.info("hello")
    finally:
        stage_logger.removeHandler(handler)
        stage_logger.setLevel(logging.NOTSET)

    assert (kept[0].source, kept[0].data_ts) == ("PackPower", context.now)
