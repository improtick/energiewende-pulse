"""SMARD tests with a fake API, so they never need the internet."""

from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from ingestion import smard_fetcher as sf

WEEK_MS = 7 * 24 * 3600 * 1000
QH_MS = 15 * 60 * 1000
# SMARD weeks start Monday 00:00 Berlin time, which is Sunday 23:00 UTC in winter.
WEEK_START = int(datetime(2026, 11, 29, 23, tzinfo=UTC).timestamp() * 1000)
INDEX = [WEEK_START - WEEK_MS, WEEK_START, WEEK_START + WEEK_MS]


def fake_get_json(_session: object, url: str) -> dict | None:
    if "/1225/TransnetBW/" in url:  # no offshore wind in Baden-Württemberg: SMARD answers 404
        return None
    if url.endswith("index_quarterhour.json"):
        return {"timestamps": INDEX}
    chunk_start = int(url.rsplit("_", 1)[1].removesuffix(".json"))
    series = [[chunk_start + i * QH_MS, 100.0] for i in range(7 * 96)]
    series[-1][1] = None  # not published yet
    return {"meta_data": {"version": 1}, "series": series}


@pytest.fixture
def fake_api(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sf, "get_json", fake_get_json)


def test_chunks_for_day_spans_two_weeks() -> None:
    # 6 Dec 2026 (UTC) crosses the chunk boundary at 23:00 UTC.
    start_ms, end_ms = sf.day_bounds_ms(date(2026, 12, 6))
    assert sf.chunks_for_day(INDEX, start_ms, end_ms) == [WEEK_START, WEEK_START + WEEK_MS]


@pytest.mark.usefixtures("fake_api")
def test_fetch_day_returns_96_quarter_hours_per_series() -> None:
    rows = sf.fetch_day(date(2026, 12, 1), session=object())  # type: ignore[arg-type]
    wind = [r for r in rows if r.series == "wind_onshore" and r.region == "50Hertz"]
    assert len(wind) == 96
    assert wind[0].interval_start_utc == datetime(2026, 12, 1, tzinfo=UTC)
    assert wind[-1].interval_start_utc == datetime(2026, 12, 1, 23, 45, tzinfo=UTC)
    assert not [r for r in rows if r.series == "wind_offshore" and r.region == "TransnetBW"]
    assert len([r for r in rows if r.series == "day_ahead_price"]) == 96


@pytest.mark.usefixtures("fake_api")
def test_day_crossing_a_chunk_boundary_is_complete() -> None:
    rows = sf.fetch_day(date(2026, 12, 6), session=object())  # type: ignore[arg-type]
    solar = sorted(r.interval_start_utc for r in rows if r.series == "solar" and r.region == "TenneT")
    assert len(solar) == 96
    assert solar[-1] - solar[0] == timedelta(hours=23, minutes=45)


@pytest.mark.usefixtures("fake_api")
def test_write_landing_is_idempotent(tmp_path: Path) -> None:
    rows = sf.fetch_day(date(2026, 12, 1), session=object())  # type: ignore[arg-type]
    first = sf.write_landing(rows, date(2026, 12, 1), str(tmp_path))
    second = sf.write_landing(rows, date(2026, 12, 1), str(tmp_path))
    assert first == second == f"{tmp_path}/smard/date=2026-12-01/part-0.parquet"
    files = list(tmp_path.rglob("*.parquet"))
    assert len(files) == 1
    assert pq.read_table(files[0]).num_rows == len(rows)


def test_empty_day_fails_loudly(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="no data"):
        sf.write_landing([], date(2026, 12, 1), str(tmp_path))


def test_parse_day_reads_an_iso_date() -> None:
    assert sf.parse_day("2026-12-07") == date(2026, 12, 7)


def test_parse_day_empty_means_yesterday_utc() -> None:
    assert sf.parse_day("") == datetime.now(UTC).date() - timedelta(days=1)
