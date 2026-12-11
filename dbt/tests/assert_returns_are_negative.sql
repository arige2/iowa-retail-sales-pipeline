-- Fails on any row where the return flag and the sign of bottles/dollars disagree.
select sale_id, sales_bottles, sales_dollars, is_return
from {{ ref('fct_sales') }}
where is_return <> (sales_bottles < 0) or (sales_bottles < 0) <> (sales_dollars < 0)
