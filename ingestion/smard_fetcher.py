"""SMARD (Bundesnetzagentur) 15-minute generation, load and price -> one Parquet file per day.

Run:  uv run python -m ingestion.smard_fetcher --date 2026-12-01

How SMARD serves data:
  {BASE_URL}/{filter}/{region}/index_quarterhour.json                    -> start times (ms) of weekly chunks
  {BASE_URL}/{filter}/{region}/{filter}_{region}_quarterhour_{ts}.json   -> {"series": [[ts_ms, value], ...]}
Each chunk holds 672 quarter-hours (one week). A UTC day can span two chunks, so we fetch every chunk that
overlaps the day. A series a zone does not have answers 404. Intervals not published yet are null.
The output path depends only on the date, so a rerun replaces the file instead of adding a second one.
"""

import argparse
import io
from bisect import bisect_right
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal

import pyarrow as pa
import pyarrow.parquet as pq
import requests
from pydantic import BaseModel
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from common.log import get_logger
from common.settings import get_settings
from ingestion.storage import write_bytes
from ingestion.zones import ZONES

BASE_URL = "https://www.smard.de/app/chart_data"

# SMARD filter IDs per series. All values are MWh per quarter-hour.
GENERATION_FILTERS: dict[str, int] = {
    "biomass": 4066,
    "hydro": 1226,
    "wind_offshore": 1225,
    "wind_onshore": 4067,
    "solar": 4068,
    "other_renewable": 1228,
    "nuclear": 1224,
    "lignite": 1223,
    "hard_coal": 4069,
    "natural_gas": 4071,
    "pumped_storage": 4070,
    "other_conventional": 1227,
    "grid_load": 410,
}
PRICE_FILTER = 4169  # day-ahead price in EUR/MWh, one price for the whole DE-LU bidding zone
PRICE_REGION = "DE-LU"

log = get_logger("smard_fetcher")


class SmardPoint(BaseModel):
    series: str
    region: str
    interval_start_utc: datetime
    value: float | None
    unit: Literal["MWh", "EUR/MWh"]


def make_session() -> requests.Session:
    retry = Retry(total=5, backoff_factor=1.0, status_forcelist=(429, 500, 502, 503, 504))
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers["User-Agent"] = "energiewende-pulse (portfolio project)"
    return session


def get_json(session: requests.Session, url: str) -> dict[str, Any] | None:
    resp = session.get(url, timeout=30)
    if resp.status_code == 404:  # this zone has no such series (e.g. offshore wind in TransnetBW)
        return None
    resp.raise_for_status()
    return resp.json()


def day_bounds_ms(day: date) -> tuple[int, int]:
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    return int(start.timestamp() * 1000), int((start + timedelta(days=1)).timestamp() * 1000)


def chunks_for_day(index: list[int], day_start_ms: int, day_end_ms: int) -> list[int]:
    """Start times of the weekly chunks that overlap [day_start, day_end)."""
    index = sorted(index)
    first = max(bisect_right(index, day_start_ms) - 1, 0)
    return [ts for ts in index[first:] if ts < day_end_ms]


def fetch_series(session: requests.Session, filter_id: int, region: str, day: date) -> list[tuple[int, float | None]]:
    base = f"{BASE_URL}/{filter_id}/{region}"
    index = get_json(session, f"{base}/index_quarterhour.json")
    if index is None:
        return []
    start_ms, end_ms = day_bounds_ms(day)
    points: list[tuple[int, float | None]] = []
    for ts in chunks_for_day(index["timestamps"], start_ms, end_ms):
        chunk = get_json(session, f"{base}/{filter_id}_{region}_quarterhour_{ts}.json") or {"series": []}
        points += [(t, v) for t, v in chunk["series"] if start_ms <= t < end_ms]
    return points


def fetch_day(day: date, session: requests.Session | None = None) -> list[SmardPoint]:
    session = session or make_session()
    jobs: list[tuple[str, int, str, Literal["MWh", "EUR/MWh"]]] = [
        (name, filter_id, zone, "MWh") for zone in ZONES for name, filter_id in GENERATION_FILTERS.items()
    ]
    jobs.append(("day_ahead_price", PRICE_FILTER, PRICE_REGION, "EUR/MWh"))
    rows: list[SmardPoint] = []
    for name, filter_id, region, unit in jobs:
        for ts, value in fetch_series(session, filter_id, region, day):
            start = datetime.fromtimestamp(ts / 1000, tz=UTC)
            rows.append(SmardPoint(series=name, region=region, interval_start_utc=start, value=value, unit=unit))
    return rows


def landing_path(landing_root: str, day: date) -> str:
    return f"{landing_root.rstrip('/')}/smard/date={day.isoformat()}/part-0.parquet"


def write_landing(rows: list[SmardPoint], day: date, landing_root: str) -> str:
    if not rows:
        raise ValueError(f"SMARD returned no data for {day}. SMARD publishes with a delay: fetch past days only.")
    fetched_at = datetime.now(UTC)
    table = pa.Table.from_pylist([{**row.model_dump(), "fetched_at": fetched_at} for row in rows])
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    return write_bytes(landing_path(landing_root, day), buffer.getvalue())


def fetch_and_write(day: date, landing_root: str | None = None) -> str:
    rows = fetch_day(day)
    path = write_landing(rows, day, landing_root or get_settings().landing_root)
    nulls = sum(row.value is None for row in rows)
    log.info("smard landed", extra={"fields": {"date": str(day), "rows": len(rows), "nulls": nulls, "path": path}})
    return path


def parse_day(value: str) -> date:
    """'' (the Databricks job default) means yesterday in UTC, so a scheduled run fetches the last full day."""
    return date.fromisoformat(value) if value else datetime.now(UTC).date() - timedelta(days=1)


def main() -> None:
    parser = argparse.ArgumentParser(description="Download one UTC day of SMARD data into the landing zone")
    parser.add_argument("--date", type=parse_day, default="", help="YYYY-MM-DD, a past day; empty = yesterday (UTC)")
    parser.add_argument(
        "--landing-root",
        default=None,
        help="override the landing root, e.g. /Volumes/energiewende_dev/bronze/landing on Databricks",
    )
    args = parser.parse_args()
    fetch_and_write(args.date, args.landing_root)


if __name__ == "__main__":
    main()
