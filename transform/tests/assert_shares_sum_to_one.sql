-- Shares of a category-day add up to one. Computed in double precision, so the tolerance
-- only absorbs summation order, which differs between engines and thread counts. A day with
-- a brand missing has no shares and sums to null, which passes: when a share must be null is
-- covered by the model's unit tests.
select category, view_date, sum(share_of_attention) as total_share
from {{ ref('fct_share_of_attention') }}
group by category, view_date
having abs(sum(share_of_attention) - 1) > 1e-9
