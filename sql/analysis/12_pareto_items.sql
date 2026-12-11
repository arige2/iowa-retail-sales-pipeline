with items as (
    select item_no, sum(sales_dollars) as dollars
    from marts.fct_sales
    group by item_no
),
cumulative as (
    select
        item_no, dollars,
        sum(dollars) over (order by dollars desc rows unbounded preceding) / sum(dollars) over () as cum_share,
        row_number() over (order by dollars desc) as item_rank,
        count(*) over () as total_items
    from items
)
select
    min(item_rank) filter (where cum_share >= 0.5) as items_for_50pct,
    min(item_rank) filter (where cum_share >= 0.8) as items_for_80pct,
    max(total_items) as total_items,
    round(100.0 * min(item_rank) filter (where cum_share >= 0.8) / max(total_items), 1) as pct_of_items_for_80pct
from cumulative;
