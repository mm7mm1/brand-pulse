# Incremental marts: before and after

DuckDB, 730 days, 3 independent runs per scale and version, median (range). Each phase runs once per run, so wall times are single samples; dbt execution seconds per model are the steadier measure. Before: git 52a4099. After: this branch.

| | 500 before | 500 after | 1500 before | 1500 after |
|---|---|---|---|---|
| full refresh, wall | 2.275 (2.118-2.293) | 2.702 (2.345-3.192) | 5.938 (5.748-6.081) | 5.509 (5.463-6.425) |
| incremental, wall | 2.108 (1.767-2.143) | 2.168 (0.979-3.346) | 5.148 (4.570-6.177) | 1.531 (1.470-1.578) |
| incremental, fct_brand_daily | 0.956 (0.818-0.984) | 0.165 (0.139-0.169) | 3.543 (2.993-4.321) | 0.429 (0.420-0.431) |
| incremental, fct_share_of_attention | 0.221 (0.201-0.226) | 0.036 (0.036-0.037) | 0.576 (0.565-0.696) | 0.058 (0.056-0.091) |
| incremental, fct_buzz_events | 0.087 (0.080-0.089) | 0.069 (0.068-0.071) | 0.245 (0.220-0.358) | 0.123 (0.120-0.154) |
| tests, wall | 3.308 (3.206-3.338) | 4.740 (4.701-5.927) | 9.089 (7.968-9.511) | 13.018 (12.105-13.830) |
| tests, assert_history_matches_the_lake | - | 3.163 (3.111-3.233) | - | 10.636 (9.722-11.200) |
