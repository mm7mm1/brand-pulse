### reconcile, duckdb: 15 brands x 365 days (5910 rows in fct_brand_daily), 3 repeats

Measured 2026-12-14T21:49:16+00:00, git 913634b. Import-only child: 0.177 s, 83 MB.

| case | mode | median s | peak RSS MB | rows fetched | verdict | keys found |
|---|---|---|---|---|---|---|
| identical | full | 0.519 | 182 | 35590 | pass | 0 |
| identical | hierarchical | 0.317 | 188 | 2478 | pass | 0 |
| corrupted | full | 0.524 | 182 | 35589 | fail | 6 |
| corrupted | hierarchical | 0.582 | 237 | 2602 | fail | 6 |

Seconds per table (last repeat): silver.stg_wiki__pageviews, config.brands, gold.fct_brand_daily, gold.fct_share_of_attention, gold.fct_buzz_events.

| case | mode | stg_wiki__pageviews | brands | fct_brand_daily | fct_share_of_attention | fct_buzz_events |
|---|---|---|---|---|---|---|
| identical | full | 0.251 | 0.011 | 0.015 | 0.022 | 0.016 |
| identical | hierarchical | 0.079 | 0.003 | 0.015 | 0.022 | 0.005 |
| corrupted | full | 0.258 | 0.012 | 0.016 | 0.023 | 0.016 |
| corrupted | hierarchical | 0.083 | 0.180 | 0.031 | 0.042 | 0.019 |

Hierarchical matches full (verdict and rows named): identical yes, corrupted yes. Corruptions: gold.fct_brand_daily update x3; gold.fct_share_of_attention update x1; gold.fct_buzz_events delete x1; config.brands update x1.
