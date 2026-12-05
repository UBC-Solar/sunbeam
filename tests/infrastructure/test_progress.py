from datetime import datetime, timedelta, timezone

from pipeline.progress import RunProgress

START = datetime(2024, 7, 16, 9, tzinfo=timezone.utc)
END = START + timedelta(hours=8)


def test_a_past_event_is_behind_by_what_is_left_of_it_not_by_the_wall_clock():
    progress = RunProgress(START, END)
    a_year_late = 365 * 86400.0

    progress.update(START + timedelta(hours=6), behind_s=a_year_late)
    assert progress.behind_s == 2 * 3600


def test_an_event_still_under_way_is_behind_the_wall_clock():
    progress = RunProgress(START, END)
    progress.update(START + timedelta(hours=1), behind_s=600.0)
    assert progress.behind_s == 600.0


def test_an_event_with_no_end_is_behind_the_wall_clock():
    progress = RunProgress(START, None)
    progress.update(START + timedelta(hours=1), behind_s=86400.0)
    assert progress.behind_s == 86400.0


def test_lag_is_how_old_the_newest_processed_data_is():
    progress = RunProgress(START, None, now=lambda: START + timedelta(seconds=61.5))
    progress.update(START + timedelta(seconds=60), live=True)
    assert progress.snapshot()["lag_s"] == 1.5
