-- Q2 Regional growth: same 8 months (Aug-Mar) compared year over year, per county.
with periods as (
    select
        c.county_name,
        sum(case when f.sale_date between '2024-08-01' and '2025-03-31' then f.sales_dollars end) as prior_8m,
        sum(case when f.sale_date between '2025-08-01' and '2026-03-31' then f.sales_dollars end) as recent_8m
    from marts.fct_sales f
    join marts.dim_county c using (county_fips)
    where c.county_fips <> '00000'
    group by c.county_name
)
select
    county_name,
    round(prior_8m)                                                 as aug24_mar25,
    round(recent_8m)                                                as aug25_mar26,
    round(100.0 * (recent_8m - prior_8m) / nullif(prior_8m, 0), 1)  as growth_pct
from periods
where prior_8m > 100000
order by growth_pct desc nulls last
limit 10;
