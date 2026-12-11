-- County x month summary with per-person spending and weather.
with sales as (
    select county_fips, to_char(sale_date, 'YYYY-MM') as year_month,
           sum(sales_dollars) as sales_dollars, sum(sales_bottles) as bottles,
           sum(sales_liters) as liters, count(distinct store_no) as active_stores
    from {{ ref('fct_sales') }}
    group by 1, 2
),
weather as (
    select county_fips, to_char(weather_date, 'YYYY-MM') as year_month,
           round(avg(temp_max_c), 1) as avg_temp_max_c,
           sum(is_snow_day::int) as snow_days,
           sum(is_rain_day::int) as rain_days
    from {{ ref('stg_weather') }}
    group by 1, 2
)
select
    s.county_fips, c.county_name, s.year_month,
    s.sales_dollars, s.bottles, s.liters, s.active_stores,
    c.population,
    round(s.sales_dollars / nullif(c.population, 0), 2) as dollars_per_person,
    w.avg_temp_max_c, w.snow_days, w.rain_days
from sales s
join {{ ref('dim_county') }} c using (county_fips)
left join weather w using (county_fips, year_month)
