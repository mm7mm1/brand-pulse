### reconcile, duckdb: 1500 brands x 730 days (1138500 rows in fct_brand_daily), 3 repeats

Measured 2026-12-14T21:55:05+00:00, git 913634b. Import-only child: 0.181 s, 83 MB.

| case | mode | median s | peak RSS MB | rows fetched | verdict | keys found |
|---|---|---|---|---|---|---|
| identical | full | 15.137 | 1090 | 6855904 | pass | 0 |
| identical | hierarchical | 14.618 | 439 | 6048 | pass | 0 |
| corrupted | full | 14.994 | 1201 | 6855903 | fail | 6 |
| corrupted | hierarchical | 15.983 | 528 | 18281 | fail | 6 |

Seconds per table (last repeat): silver.stg_wiki__pageviews, config.brands, gold.fct_brand_daily, gold.fct_share_of_attention, gold.fct_buzz_events.

| case | mode | stg_wiki__pageviews | brands | fct_brand_daily | fct_share_of_attention | fct_buzz_events |
|---|---|---|---|---|---|---|
| identical | full | 14.424 | 0.014 | 0.247 | 0.354 | 0.023 |
| identical | hierarchical | 13.389 | 0.008 | 0.421 | 0.519 | 0.050 |
| corrupted | full | 13.822 | 0.013 | 0.272 | 0.385 | 0.023 |
| corrupted | hierarchical | 14.385 | 0.225 | 0.403 | 0.554 | 0.083 |

Hierarchical matches full (verdict and rows named): identical yes, corrupted yes. Corruptions: gold.fct_brand_daily update x3; gold.fct_share_of_attention update x1; gold.fct_buzz_events delete x1; config.brands update x1.
