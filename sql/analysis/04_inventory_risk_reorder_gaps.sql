-- Q4 Inventory risk: store + item pairs that reorder regularly but have gone quiet for
-- more than 3x their normal reorder gap (within the last 90 days), while the item still
-- sells elsewhere. Likely a stockout or a dropped product.
with as_of as (
    select max(sale_date) as as_of_date from marts.fct_sales
),
orders as (
    select distinct store_no, item_no, sale_date
    from marts.fct_sales
    where not is_return
),
gaps as (
    select
        store_no, item_no, sale_date,
        sale_date - lag(sale_date) over (partition by store_no, item_no order by sale_date) as gap_days
    from orders
),
pattern as (
    select store_no, item_no, count(*) as orders, avg(gap_days) as avg_gap_days, max(sale_date) as last_order
    from gaps
    group by store_no, item_no
    having count(*) >= 6
),
still_selling as (
    select item_no
    from marts.fct_sales, as_of
    where sale_date > as_of_date - 30
    group by item_no
    having count(distinct store_no) >= 10
)
select
    s.store_name,
    s.store_city,
    p.item_name,
    pt.orders,
    round(pt.avg_gap_days, 1)                                    as usual_gap_days,
    a.as_of_date - pt.last_order                                 as days_since_last_order,
    round((a.as_of_date - pt.last_order) / pt.avg_gap_days, 1)   as times_usual_gap
from pattern pt
cross join as_of a
join still_selling ss using (item_no)
join marts.dim_store s using (store_no)
join marts.dim_product p using (item_no)
where a.as_of_date - pt.last_order > 3 * pt.avg_gap_days
  and a.as_of_date - pt.last_order <= 90
  and pt.avg_gap_days <= 14
order by pt.orders desc, times_usual_gap desc
limit 15;
