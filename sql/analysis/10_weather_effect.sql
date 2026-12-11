with daily as (
    select f.county_fips, f.sale_date, sum(f.sales_dollars) as dollars
    from marts.fct_sales f
    group by 1, 2
),
joined as (
    select d.dollars, w.is_snow_day
    from daily d
    join staging.stg_weather w on w.county_fips = d.county_fips and w.weather_date = d.sale_date
    join marts.dim_date dd on dd.date_day = d.sale_date
    where not dd.is_weekend
)
select
    case when is_snow_day then 'snow day (1 cm or more)' else 'no snow' end as day_type,
    count(*) as county_days,
    round(avg(dollars)) as avg_dollars_per_county_day
from joined
group by 1
order by 1;
