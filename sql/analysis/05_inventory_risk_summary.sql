with as_of as (select max(sale_date) as as_of_date from marts.fct_sales),
orders as (select distinct store_no, item_no, sale_date from marts.fct_sales where not is_return),
gaps as (
    select store_no, item_no, sale_date,
           sale_date - lag(sale_date) over (partition by store_no, item_no order by sale_date) as gap_days
    from orders
),
pattern as (
    select store_no, item_no, count(*) as orders, avg(gap_days) as avg_gap, max(sale_date) as last_order
    from gaps group by store_no, item_no having count(*) >= 6
)
select
    c.county_name,
    count(*) as regular_pairs,
    count(*) filter (where a.as_of_date - p.last_order > 3 * p.avg_gap and a.as_of_date - p.last_order <= 90) as at_risk_pairs,
    round(100.0 * count(*) filter (where a.as_of_date - p.last_order > 3 * p.avg_gap and a.as_of_date - p.last_order <= 90) / count(*), 1) as at_risk_pct
from pattern p
cross join as_of a
join marts.dim_store s using (store_no)
join marts.dim_county c on c.county_fips = s.county_fips
group by c.county_name
having count(*) >= 200
order by at_risk_pct desc
limit 10;
