### duckdb: 150 brands x 730 days (114000 rows), 5 query repeats

Measured 2026-12-14T20:08:24+00:00 on macOS-27.0.1-arm64-arm-64bit, 10 CPUs, git d2fd590.

| phase | median s | first s | min s | max s | warehouse s | bytes scanned | est. USD |
|---|---|---|---|---|---|---|---|
| seed | 1.727 | 1.727 | 1.727 | 1.727 | 0.030 | n/a | n/a |
| full_refresh | 1.370 | 1.370 | 1.370 | 1.370 | 0.783 | n/a | n/a |
| tests | 1.520 | 1.520 | 1.520 | 1.520 | 2.840 | n/a | n/a |
| incremental | 1.277 | 1.277 | 1.277 | 1.277 | 0.698 | n/a | n/a |
| query:top_share_last_30_days | 0.002 | 0.005 | 0.002 | 0.005 | n/a | n/a | n/a |
| query:monthly_views_by_category | 0.003 | 0.004 | 0.003 | 0.004 | n/a | n/a | n/a |
| query:buzz_events_per_brand | 0.001 | 0.001 | 0.000 | 0.001 | n/a | n/a | n/a |
| query:latest_week_over_week | 0.001 | 0.001 | 0.001 | 0.001 | n/a | n/a | n/a |
| reconcile_self | 1.709 | 1.709 | 1.709 | 1.709 | n/a | n/a | n/a |
