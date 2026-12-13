from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

from scripts.check_comments_freshness import evaluate_mirror_age

NOW = datetime(2026, 12, 11, 23, 30, tzinfo=timezone.utc)


def _published(hours_ago: float) -> str:
    """An HTTP Last-Modified header for a mirror published `hours_ago` before NOW."""
    return format_datetime(NOW - timedelta(hours=hours_ago))


def test_flags_a_multi_day_stall():
    # #263: the publish died, comments.parquet frozen for days.
    failure = evaluate_mirror_age(_published(72), NOW, 48.0)
    assert failure is not None
    assert "may have stopped" in failure


def test_passes_a_freshly_published_mirror():
    assert evaluate_mirror_age(_published(2), NOW, 48.0) is None


def test_does_not_page_a_slow_but_healthy_publish():
    # The publish runs up to 180 min and can finish after the check cron, so a
    # ~26h-old mirror is a slow-but-successful day, not a stall. Must not flag.
    assert evaluate_mirror_age(_published(26), NOW, 48.0) is None


def test_flags_a_missing_last_modified_header():
    failure = evaluate_mirror_age(None, NOW, 48.0)
    assert failure is not None
    assert "no Last-Modified" in failure


def test_flags_an_unparseable_last_modified():
    failure = evaluate_mirror_age("not a date", NOW, 48.0)
    assert failure is not None
    assert "unparseable" in failure


def test_threshold_boundary():
    assert evaluate_mirror_age(_published(48), NOW, 48.0) is None
    assert evaluate_mirror_age(_published(48.5), NOW, 48.0) is not None
