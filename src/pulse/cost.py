"""Cost estimates from what a warehouse reported about a run. Estimates, never bills.

Snowflake bills a virtual warehouse per second while it runs, with a minimum of 60 seconds
each time it resumes, and it keeps running until AUTO_SUSPEND seconds after its last query.
Summing query execution times therefore undercounts: three 2-second queries a minute apart
on a warehouse with AUTO_SUSPEND = 60 bill about 3 x 62 s, not 6 s. `snowflake_estimate`
rebuilds the billed periods from the queries' start and end times:

    queries less than AUTO_SUSPEND apart share one running period;
    a period lasts from its first query's start to its last query's end + AUTO_SUSPEND;
    each period bills max(60 s, its length); credits = seconds / 3600 x credits per hour.

It assumes the warehouse serves only these queries and was suspended before the first one;
Snowflake may also suspend later than AUTO_SUSPEND. Cloud services (compilation, metadata,
PUT) are billed only above 10% of the day's warehouse credits, an account-wide daily rule
that one run cannot see; the estimate reports them and the share that would exceed 10% if
this run were the whole day. Storage is reported in bytes, priced only with a price given.

The bill itself: SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY (up to 3 hours late)
and BigQuery's INFORMATION_SCHEMA.JOBS (total_bytes_billed). docs/benchmarks.md has both
queries.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import asdict, dataclass
from typing import Any

# Standard warehouses, credits per hour
CREDITS_PER_HOUR = {
    "X-Small": 1,
    "Small": 2,
    "Medium": 4,
    "Large": 8,
    "X-Large": 16,
    "2X-Large": 32,
    "3X-Large": 64,
    "4X-Large": 128,
}
MIN_BILLED_SECONDS = 60
CLOUD_SERVICES_FREE_SHARE = 0.10
TIB = 2**40


@dataclass(frozen=True)
class SnowflakeEstimate:
    queries: int
    resumes: int
    execution_seconds: float  # what the queries themselves took
    billed_seconds: float  # with the 60 s minimum per resume and the idle tail
    warehouse_credits: float
    cloud_services_credits: float | None
    cloud_services_billable_credits: float | None  # above 10% of warehouse credits
    storage_bytes: int | None
    estimated_usd: float
    assumptions: str

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def billed_periods(
    intervals: Iterable[tuple[float, float]], auto_suspend_seconds: int
) -> list[tuple[float, float]]:
    """Running periods of a warehouse, (start, end) in seconds, idle tail included."""
    periods: list[list[float]] = []
    for start, end in sorted(intervals):
        if periods and start <= periods[-1][1]:
            periods[-1][1] = max(periods[-1][1], end + auto_suspend_seconds)
        else:
            periods.append([start, end + auto_suspend_seconds])
    return [(a, b) for a, b in periods]


def snowflake_estimate(
    intervals: list[tuple[float, float]],
    warehouse_size: str,
    usd_per_credit: float,
    auto_suspend_seconds: int,
    cloud_services_credits: float | None = None,
    storage_bytes: int | None = None,
    usd_per_tb_month: float | None = None,
) -> SnowflakeEstimate:
    if warehouse_size not in CREDITS_PER_HOUR:
        raise ValueError(f"unknown warehouse size {warehouse_size!r}: {sorted(CREDITS_PER_HOUR)}")
    periods = billed_periods(intervals, auto_suspend_seconds)
    billed = sum(max(MIN_BILLED_SECONDS, end - start) for start, end in periods)
    credits = billed / 3600 * CREDITS_PER_HOUR[warehouse_size]
    billable_cs = (
        None
        if cloud_services_credits is None
        else max(0.0, cloud_services_credits - CLOUD_SERVICES_FREE_SHARE * credits)
    )
    usd = (credits + (billable_cs or 0.0)) * usd_per_credit
    if storage_bytes is not None and usd_per_tb_month is not None:
        usd += storage_bytes / 1e12 * usd_per_tb_month  # one month of what the run left
    return SnowflakeEstimate(
        queries=len(intervals),
        resumes=len(periods),
        execution_seconds=sum(end - start for start, end in intervals),
        billed_seconds=billed,
        warehouse_credits=credits,
        cloud_services_credits=cloud_services_credits,
        cloud_services_billable_credits=billable_cs,
        storage_bytes=storage_bytes,
        estimated_usd=usd,
        assumptions=(
            f"{warehouse_size} at {usd_per_credit} USD/credit, AUTO_SUSPEND {auto_suspend_seconds}"
            " s, warehouse dedicated and suspended at the start; cloud services above 10% of "
            "this run's warehouse credits; storage only if a price was given"
        ),
    )


def bigquery_usd(bytes_billed: int | None, usd_per_tib: float) -> float | None:
    """On-demand analysis price. bytes_billed already includes BigQuery's minimum of 10 MB
    per table a query references; the monthly free tier is not subtracted."""
    return None if bytes_billed is None else bytes_billed / TIB * usd_per_tib
