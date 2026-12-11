with as_of as (
    select max(sale_date) as as_of_date from {{ ref('fct_sales') }}
),
orders as (
    select distinct store_no, item_no, sale_date
    from {{ ref('fct_sales') }}
    where not is_return
),
gaps as (
    select store_no, item_no, sale_date,
           sale_date - lag(sale_date) over (partition by store_no, item_no order by sale_date) as gap_days
    from orders
),
pattern as (
    select store_no, item_no, count(*) as orders, avg(gap_days) as avg_gap_days, max(sale_date) as last_order_date
    from gaps
    group by store_no, item_no
    having count(*) >= 6
)
select
    pt.store_no,
    s.store_name,
    s.store_city,
    s.county_fips,
    pt.item_no,
    p.item_name,
    p.category_name,
    pt.orders,
    round(pt.avg_gap_days, 1) as usual_gap_days,
    pt.last_order_date,
    a.as_of_date - pt.last_order_date as days_quiet,
    round((a.as_of_date - pt.last_order_date) / pt.avg_gap_days, 1) as times_usual_gap,
    a.as_of_date
from pattern pt
cross join as_of a
join {{ ref('dim_store') }} s using (store_no)
join {{ ref('dim_product') }} p using (item_no)
where a.as_of_date - pt.last_order_date > 3 * pt.avg_gap_days
  and a.as_of_date - pt.last_order_date <= 90
  and pt.avg_gap_days <= 14
