from datetime import UTC, date, datetime

import pyarrow.compute as pc
import pytest

from pulse.config import Brand
from pulse.ingest import default_window, months_between, run
from pulse.lake import Lake
from pulse.wiki import SourceError

NIKE = Brand("nike", "Nike", "sportswear", "en.wikipedia", "Nike,_Inc.")
PUMA = Brand("puma", "Puma", "sportswear", "en.wikipedia", "Puma_(brand)")
NOW = datetime(2026, 11, 4, 6, tzinfo=UTC)


class FakeClient:
    """Returns `views_per_day` for every day of the asked range; raises for `failing`."""

    def __init__(self, views_per_day=10, failing=()):
        self.views, self.failing, self.calls = views_per_day, set(failing), []

    def daily_views(self, project, article, start, end):
        self.calls.append((article, start, end))
        if article in self.failing:
            raise SourceError(429, "rate limited")
        days = (end - start).days + 1
        return [
            {
                "timestamp": f"{date.fromordinal(start.toordinal() + i):%Y%m%d}00",
                "views": self.views,
            }
            for i in range(days)
        ]


def test_default_window_ends_yesterday():
    assert default_window(date(2026, 11, 10), 3) == (date(2026, 11, 7), date(2026, 11, 9))


def test_months_between_crosses_year():
    assert months_between(date(2025, 12, 30), date(2026, 1, 2)) == [
        date(2025, 12, 1),
        date(2026, 1, 1),
    ]


def test_window_across_months_writes_one_file_per_brand_month(tmp_path):
    lake, client = Lake(str(tmp_path)), FakeClient()
    summary = run([NIKE, PUMA], client, lake, date(2026, 10, 30), date(2026, 11, 2), now=NOW)

    # one call per brand, from the first day of the first month to yesterday
    assert sorted(c[1:] for c in client.calls) == [(date(2026, 10, 1), date(2026, 11, 3))] * 2
    assert len(summary.written) == 4
    october = lake.read_slice(lake.slice_path("pageviews", date(2026, 10, 1), "nike"))
    assert october.num_rows == 31  # the whole month is rewritten, not just the window


def test_rerun_replaces_slices_instead_of_appending(tmp_path):
    lake = Lake(str(tmp_path))
    run([NIKE], FakeClient(views_per_day=10), lake, date(2026, 11, 1), date(2026, 11, 3), now=NOW)
    run([NIKE], FakeClient(views_per_day=7), lake, date(2026, 11, 1), date(2026, 11, 3), now=NOW)

    table = lake.read_slice(lake.slice_path("pageviews", date(2026, 11, 1), "nike"))
    assert table.num_rows == 3
    assert pc.sum(table.column("views")).as_py() == 21  # restated values, no duplicates
    assert not list(tmp_path.rglob("*.tmp"))


def test_failed_brand_keeps_its_previous_file(tmp_path, caplog):
    lake = Lake(str(tmp_path))
    run(
        [NIKE, PUMA],
        FakeClient(views_per_day=10),
        lake,
        date(2026, 11, 1),
        date(2026, 11, 3),
        now=NOW,
    )
    summary = run(
        [NIKE, PUMA],
        FakeClient(views_per_day=99, failing={"Puma_(brand)"}),
        lake,
        date(2026, 11, 1),
        date(2026, 11, 3),
        now=NOW,
    )

    puma = lake.read_slice(lake.slice_path("pageviews", date(2026, 11, 1), "puma"))
    assert pc.sum(puma.column("views")).as_py() == 30  # untouched
    assert summary.describe_failures() == "puma: 429"
    assert "skipped 1 of 2 brands" in caplog.text


def test_all_brands_failed_raises_and_writes_nothing(tmp_path):
    lake = Lake(str(tmp_path))
    with pytest.raises(RuntimeError, match="all 2 brands failed - lake not touched; nike: 429"):
        run(
            [NIKE, PUMA],
            FakeClient(failing={"Nike,_Inc.", "Puma_(brand)"}),
            lake,
            date(2026, 11, 1),
            date(2026, 11, 3),
            now=NOW,
        )
    assert not list(tmp_path.rglob("*.parquet"))


class RenamedArticleClient:
    """`New_title` misses Nov 2 (zero views) and Nov 4 (not published yet); the old title
    still gets redirect hits; a third former title has no traffic at all."""

    def daily_views(self, project, article, start, end):
        if article == "Gone_title":
            raise SourceError(404, "no pageviews")
        if article == "Old_title":
            return [{"timestamp": "2026110100", "views": 5}]
        return [{"timestamp": "2026110100", "views": 1}, {"timestamp": "2026110300", "views": 3}]


def test_former_titles_are_summed_and_quiet_days_written_as_zero(tmp_path):
    lake = Lake(str(tmp_path))
    brand = Brand("claude", "Claude", "ai", "en.wikipedia", "New_title|Old_title|Gone_title")
    run([brand], RenamedArticleClient(), lake, date(2026, 11, 1), date(2026, 11, 4), now=NOW)

    table = lake.read_slice(lake.slice_path("pageviews", date(2026, 11, 1), "claude"))
    assert table.column("date").to_pylist() == [date(2026, 11, d) for d in (1, 2, 3)]
    assert table.column("views").to_pylist() == [6, 0, 3]


def test_missing_current_title_fails_the_brand(tmp_path):
    lake = Lake(str(tmp_path))
    brand = Brand("x", "X", "ai", "en.wikipedia", "Gone_title|Old_title")
    with pytest.raises(RuntimeError, match="x: 404"):
        run([brand], RenamedArticleClient(), lake, date(2026, 11, 1), date(2026, 11, 3), now=NOW)


def nike_days(lake, month=date(2026, 11, 1)):
    return lake.read_slice(lake.slice_path("pageviews", month, "nike")).column("date").to_pylist()


@pytest.mark.parametrize(
    ("start", "end", "last_day"),
    [
        (date(2026, 10, 5), date(2026, 10, 15), date(2026, 10, 31)),  # a past month: all of it
        (date(2026, 11, 5), date(2026, 11, 9), date(2026, 11, 20)),  # this month: to yesterday
    ],
)
def test_a_backfill_ending_inside_a_month_keeps_the_rest_of_it(tmp_path, start, end, last_day):
    lake, now = Lake(str(tmp_path)), datetime(2026, 11, 21, 6, tzinfo=UTC)
    run([NIKE], FakeClient(10), lake, date(2026, 10, 1), date(2026, 11, 20), now=now)
    summary = run([NIKE], FakeClient(12), lake, start, end, now=now)

    assert not summary.failed
    assert max(nike_days(lake, start.replace(day=1))) == last_day


class UntilClient(FakeClient):
    """The API as of some day: nothing after `published` for the `late` titles."""

    def __init__(self, published, late, **kwargs):
        super().__init__(**kwargs)
        self.published, self.late = published, set(late)

    def daily_views(self, project, article, start, end):
        items = super().daily_views(project, article, start, end)
        if article not in self.late:
            return items
        return [i for i in items if i["timestamp"][:8] <= f"{self.published:%Y%m%d}"]


def test_a_source_that_returns_less_than_the_lake_holds_does_not_replace_it(tmp_path, caplog):
    lake = Lake(str(tmp_path))
    window = date(2026, 10, 30), date(2026, 11, 3)
    run([NIKE, PUMA], FakeClient(10), lake, *window, now=NOW)

    shorter = UntilClient(date(2026, 11, 1), {"Nike,_Inc."}, views_per_day=99)
    summary = run([NIKE, PUMA], shorter, lake, *window, now=NOW)
    assert "nike: source ends 2026-11-01, the lake has data to 2026-11-03" in caplog.text
    assert summary.failed.keys() == {"nike"}
    for month in (date(2026, 10, 1), date(2026, 11, 1)):  # no month of the brand is replaced
        nike = lake.read_slice(lake.slice_path("pageviews", month, "nike"))
        assert set(nike.column("views").to_pylist()) == {10}

    # the whole last month gone is the same loss, although there is no slice to compare
    gone = UntilClient(date(2026, 10, 31), {"Nike,_Inc."})
    assert run([NIKE, PUMA], gone, lake, *window, now=NOW).failed.keys() == {"nike"}
    assert max(nike_days(lake)) == date(2026, 11, 3)


def test_a_brand_without_the_latest_day_is_reported_as_behind(tmp_path, caplog):
    client = UntilClient(date(2026, 11, 2), {"Nike,_Inc."})
    window = date(2026, 11, 1), date(2026, 11, 3)
    summary = run([NIKE, PUMA], client, Lake(str(tmp_path)), *window, now=NOW)
    assert not summary.failed
    assert summary.behind() == {"nike": date(2026, 11, 2)}
    assert "latest day is missing for: nike ends 2026-11-02" in caplog.text


def test_a_day_only_a_former_title_returned_is_not_the_brands_day(tmp_path):
    # The redirect hits of the old title arrive first: 5 views would pass for the whole day
    lake = Lake(str(tmp_path))
    brand = Brand("nike", "Nike", "sportswear", "en.wikipedia", "New_title|Old_title")
    client = UntilClient(date(2026, 11, 2), {"New_title"}, views_per_day=5)
    run([brand], client, lake, date(2026, 11, 1), date(2026, 11, 3), now=NOW)
    assert max(nike_days(lake)) == date(2026, 11, 2)


def test_a_month_before_a_rename_keeps_the_days_of_the_former_title(tmp_path):
    # In September the current title was a redirect that got its last hit on the 18th
    lake = Lake(str(tmp_path))
    brand = Brand("nike", "Nike", "sportswear", "en.wikipedia", "New_title|Old_title")
    client = UntilClient(date(2026, 9, 18), {"New_title"})
    for _ in range(2):  # an empty lake, then one that already holds the month
        summary = run([brand], client, lake, date(2026, 9, 1), date(2026, 9, 30), now=NOW)
        assert not summary.failed
        assert len(nike_days(lake, date(2026, 9, 1))) == 30


class NewArticleClient(FakeClient):
    """An article created on `born`: the API has no rows before it."""

    def __init__(self, born, **kwargs):
        super().__init__(**kwargs)
        self.born = born

    def daily_views(self, project, article, start, end):
        return super().daily_views(project, article, max(start, self.born), end)


def test_days_before_an_article_existed_are_absent_not_zero(tmp_path):
    lake = Lake(str(tmp_path))
    client = NewArticleClient(date(2026, 10, 20))
    run([NIKE], client, lake, date(2026, 9, 1), date(2026, 11, 3), now=NOW)

    assert not lake.exists(lake.slice_path("pageviews", date(2026, 9, 1), "nike"))
    assert min(nike_days(lake, date(2026, 10, 1))) == date(2026, 10, 20)


def test_a_quiet_first_day_of_a_running_series_is_still_a_zero(tmp_path):
    lake = Lake(str(tmp_path))
    run([NIKE], FakeClient(), lake, date(2026, 10, 1), date(2026, 10, 31), now=NOW)
    # the API leaves out 1 November, a day with no views, and the window starts there
    quiet_start = NewArticleClient(date(2026, 11, 2))
    run([NIKE], quiet_start, lake, date(2026, 11, 1), date(2026, 11, 3), now=NOW)

    november = lake.read_slice(lake.slice_path("pageviews", date(2026, 11, 1), "nike"))
    assert november.column("views").to_pylist() == [0, 10, 10]
