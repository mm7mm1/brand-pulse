### duckdb: 15 brands x 365 days (5925 rows), 5 query repeats

Measured 2026-12-14T20:08:11+00:00 on macOS-27.0.1-arm64-arm-64bit, 10 CPUs, git d2fd590.

| phase | median s | first s | min s | max s | warehouse s | bytes scanned | est. USD |
|---|---|---|---|---|---|---|---|
| seed | 1.827 | 1.827 | 1.827 | 1.827 | 0.037 | n/a | n/a |
| full_refresh | 0.966 | 0.966 | 0.966 | 0.966 | 0.207 | n/a | n/a |
| tests | 0.950 | 0.950 | 0.950 | 0.950 | 0.855 | n/a | n/a |
| incremental | 0.813 | 0.813 | 0.813 | 0.813 | 0.177 | n/a | n/a |
| query:top_share_last_30_days | 0.001 | 0.002 | 0.000 | 0.002 | n/a | n/a | n/a |
| query:monthly_views_by_category | 0.001 | 0.002 | 0.001 | 0.002 | n/a | n/a | n/a |
| query:buzz_events_per_brand | 0.000 | 0.001 | 0.000 | 0.001 | n/a | n/a | n/a |
| query:latest_week_over_week | 0.000 | 0.000 | 0.000 | 0.000 | n/a | n/a | n/a |
| reconcile_self | 0.177 | 0.177 | 0.177 | 0.177 | n/a | n/a | n/a |
