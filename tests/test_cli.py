"""`pulse ingest` end to end, with both Wikimedia APIs replaced."""

import logging
from datetime import UTC, datetime, timedelta

import pytest
import requests

from pulse import cli, config
from pulse.config import Brand
from pulse.synthetic import SyntheticClient

BRANDS = [
    Brand("nike", "Nike", "sportswear", "en.wikipedia", "Nike,_Inc."),
    Brand("puma", "Puma", "sportswear", "en.wikipedia", "Puma_(brand)"),
]


@pytest.fixture
def wikimedia(tmp_path, monkeypatch):
    """`redirects` is what the action API reports, `late` the titles without the last day."""

    class Wikimedia(SyntheticClient):
        redirects: dict = {}
        late: set = set()

        def daily_views(self, project, article, start, end):
            items = super().daily_views(project, article, start, end)
            return items[:-1] if article in Wikimedia.late else items

    monkeypatch.setattr(config, "LAKE_URI", str(tmp_path))
    monkeypatch.setattr(config, "load_brands", lambda: BRANDS)
    monkeypatch.setattr(cli, "WikiClient", lambda limiter: Wikimedia())
    monkeypatch.setattr(cli, "find_redirects", lambda titles, project: Wikimedia.redirects)
    # main() replaces the root handlers, which would detach caplog
    monkeypatch.setattr(cli, "setup_logging", lambda json_format: None)
    return Wikimedia


def written(tmp_path):
    return {f.stem for f in tmp_path.rglob("*.parquet")}


def test_a_renamed_brand_is_skipped_and_named_in_an_error(wikimedia, tmp_path, caplog):
    wikimedia.redirects = {"Nike,_Inc.": "Nike"}
    cli.main(["ingest"])
    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert errors == [
        "brand registry: nike: Nike,_Inc. redirects to Nike - skipped, its previous files kept"
    ]
    assert written(tmp_path) == {"puma"}  # a trickle of redirect hits is not nike's views

    with pytest.raises(SystemExit, match="--strict: nike: Nike,_Inc. redirects to Nike"):
        cli.main(["ingest", "--strict"])
    with pytest.raises(SystemExit, match="nothing to ingest"):
        cli.main(["ingest", "--brand", "nike"])


def test_ingestion_goes_on_when_the_registry_check_cannot_run(
    wikimedia, tmp_path, monkeypatch, caplog
):
    def down(titles, project):
        raise requests.ConnectionError("action API is down")

    monkeypatch.setattr(cli, "find_redirects", down)
    cli.main(["ingest"])
    assert "registry check did not run" in caplog.text
    assert written(tmp_path) == {"nike", "puma"}


def test_strict_fails_when_a_brand_misses_the_latest_day(wikimedia):
    wikimedia.late = {"Puma_(brand)"}
    last = datetime.now(UTC).date() - timedelta(days=2)
    cli.main(["ingest"])  # the daily run carries on without it
    with pytest.raises(SystemExit, match=f"--strict: latest day missing: puma ends {last}"):
        cli.main(["ingest", "--strict"])
