### reconcile, duckdb: 500 brands x 730 days (379500 rows in fct_brand_daily), 3 repeats

Measured 2026-12-14T21:51:15+00:00, git 913634b. Import-only child: 0.183 s, 83 MB.

| case | mode | median s | peak RSS MB | rows fetched | verdict | keys found |
|---|---|---|---|---|---|---|
| identical | full | 5.230 | 592 | 2285270 | pass | 0 |
| identical | hierarchical | 5.182 | 268 | 6040 | pass | 0 |
| corrupted | full | 5.389 | 746 | 2285269 | fail | 6 |
| corrupted | hierarchical | 5.460 | 315 | 10115 | fail | 6 |

Seconds per table (last repeat): silver.stg_wiki__pageviews, config.brands, gold.fct_brand_daily, gold.fct_share_of_attention, gold.fct_buzz_events.

| case | mode | stg_wiki__pageviews | brands | fct_brand_daily | fct_share_of_attention | fct_buzz_events |
|---|---|---|---|---|---|---|
| identical | full | 4.553 | 0.016 | 0.152 | 0.231 | 0.024 |
| identical | hierarchical | 4.485 | 0.005 | 0.244 | 0.230 | 0.022 |
| corrupted | full | 4.798 | 0.013 | 0.130 | 0.192 | 0.019 |
| corrupted | hierarchical | 4.493 | 0.180 | 0.229 | 0.250 | 0.037 |

Hierarchical matches full (verdict and rows named): identical yes, corrupted yes. Corruptions: gold.fct_brand_daily update x3; gold.fct_share_of_attention update x1; gold.fct_buzz_events delete x1; config.brands update x1.
