-- Shares of a category-day add up to one. Computed in double precision, so the tolerance
-- only absorbs summation order, which differs between engines and thread counts.
select category, view_date, sum(share_of_attention) as total_share
from {{ ref('fct_share_of_attention') }}
group by category, view_date
having abs(sum(share_of_attention) - 1) > 1e-9
