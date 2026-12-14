### duckdb: 500 brands x 730 days (380000 rows), 5 query repeats

Measured 2026-12-14T20:08:53+00:00 on macOS-27.0.1-arm64-arm-64bit, 10 CPUs, git d2fd590.

| phase | median s | first s | min s | max s | warehouse s | bytes scanned | est. USD |
|---|---|---|---|---|---|---|---|
| seed | 1.727 | 1.727 | 1.727 | 1.727 | 0.032 | n/a | n/a |
| full_refresh | 2.572 | 2.572 | 2.572 | 2.572 | 1.931 | n/a | n/a |
| tests | 3.185 | 3.185 | 3.185 | 3.185 | 8.259 | n/a | n/a |
| incremental | 2.293 | 2.293 | 2.293 | 2.293 | 1.610 | n/a | n/a |
| query:top_share_last_30_days | 0.002 | 0.002 | 0.001 | 0.002 | n/a | n/a | n/a |
| query:monthly_views_by_category | 0.003 | 0.003 | 0.003 | 0.003 | n/a | n/a | n/a |
| query:buzz_events_per_brand | 0.001 | 0.001 | 0.000 | 0.001 | n/a | n/a | n/a |
| query:latest_week_over_week | 0.001 | 0.001 | 0.001 | 0.001 | n/a | n/a | n/a |
| reconcile_self | 5.025 | 5.025 | 5.025 | 5.025 | n/a | n/a | n/a |
