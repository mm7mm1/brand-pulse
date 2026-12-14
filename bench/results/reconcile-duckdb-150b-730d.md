### reconcile, duckdb: 150 brands x 730 days (113850 rows in fct_brand_daily), 3 repeats

Measured 2026-12-14T21:49:51+00:00, git 913634b. Import-only child: 0.178 s, 83 MB.

| case | mode | median s | peak RSS MB | rows fetched | verdict | keys found |
|---|---|---|---|---|---|---|
| identical | full | 2.059 | 502 | 685630 | pass | 0 |
| identical | hierarchical | 1.929 | 214 | 5750 | pass | 0 |
| corrupted | full | 2.008 | 395 | 685629 | fail | 6 |
| corrupted | hierarchical | 2.221 | 255 | 6982 | fail | 6 |

Seconds per table (last repeat): silver.stg_wiki__pageviews, config.brands, gold.fct_brand_daily, gold.fct_share_of_attention, gold.fct_buzz_events.

| case | mode | stg_wiki__pageviews | brands | fct_brand_daily | fct_share_of_attention | fct_buzz_events |
|---|---|---|---|---|---|---|
| identical | full | 1.624 | 0.012 | 0.072 | 0.111 | 0.016 |
| identical | hierarchical | 1.349 | 0.004 | 0.183 | 0.181 | 0.016 |
| corrupted | full | 1.565 | 0.013 | 0.082 | 0.121 | 0.018 |
| corrupted | hierarchical | 1.377 | 0.186 | 0.199 | 0.211 | 0.032 |

Hierarchical matches full (verdict and rows named): identical yes, corrupted yes. Corruptions: gold.fct_brand_daily update x3; gold.fct_share_of_attention update x1; gold.fct_buzz_events delete x1; config.brands update x1.
