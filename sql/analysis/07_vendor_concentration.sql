with cat_vendor as (
    select p.category_name, p.vendor_name, sum(f.sales_dollars) as dollars
    from marts.fct_sales f
    join marts.dim_product p using (item_no)
    group by 1, 2
),
shares as (
    select
        category_name, vendor_name, dollars,
        100.0 * dollars / sum(dollars) over (partition by category_name) as share_pct,
        sum(dollars) over (partition by category_name) as category_dollars
    from cat_vendor
)
select
    category_name,
    round(max(category_dollars)) as category_dollars,
    count(*) as vendors,
    (array_agg(vendor_name order by share_pct desc))[1] as top_vendor,
    round(max(share_pct), 1) as top_vendor_share_pct,
    round(sum(share_pct * share_pct)) as hhi
from shares
group by category_name
having max(category_dollars) > 1000000
order by hhi desc
limit 10;
