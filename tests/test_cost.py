import pytest

from pulse.cost import TIB, bigquery_usd, billed_periods, snowflake_estimate


def test_queries_further_apart_than_auto_suspend_each_resume_the_warehouse():
    # three 2-second queries 70 s apart, AUTO_SUSPEND 60: three periods of 62 s, not 6 s
    est = snowflake_estimate([(0, 2), (70, 72), (140, 142)], "X-Small", 3.0, 60)
    assert est.resumes == 3 and est.execution_seconds == 6
    assert est.billed_seconds == 3 * 62
    assert est.estimated_usd == pytest.approx(186 / 3600 * 3.0)


def test_queries_within_auto_suspend_share_one_period():
    assert billed_periods([(30, 35), (0, 2)], 60) == [(0, 95)]
    assert snowflake_estimate([(0, 2), (30, 35)], "Small", 2.0, 60).billed_seconds == 95


def test_a_short_resume_bills_the_minute():
    est = snowflake_estimate([(0, 1)], "X-Small", 3.0, auto_suspend_seconds=0)
    assert est.billed_seconds == 60 and est.warehouse_credits == pytest.approx(1 / 60)


def test_cloud_services_count_only_above_ten_percent_of_warehouse_credits():
    est = snowflake_estimate([(0, 3540)], "X-Small", 3.0, 60, cloud_services_credits=0.15)
    assert est.warehouse_credits == pytest.approx(1.0)
    assert est.cloud_services_billable_credits == pytest.approx(0.05)
    assert est.estimated_usd == pytest.approx(1.05 * 3.0)


def test_storage_is_priced_only_when_a_price_is_given():
    base = snowflake_estimate([(0, 1)], "X-Small", 3.0, 60, storage_bytes=10**12)
    priced = snowflake_estimate(
        [(0, 1)], "X-Small", 3.0, 60, storage_bytes=10**12, usd_per_tb_month=20.0
    )
    assert priced.estimated_usd == pytest.approx(base.estimated_usd + 20.0)


def test_unknown_size_and_unreported_bytes():
    with pytest.raises(ValueError, match="unknown warehouse size"):
        snowflake_estimate([], "Tiny", 3.0, 60)
    assert bigquery_usd(None, 6.25) is None
    assert bigquery_usd(TIB, 6.25) == 6.25
