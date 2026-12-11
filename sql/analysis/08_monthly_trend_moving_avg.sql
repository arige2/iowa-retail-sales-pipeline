with monthly as (
    select to_char(sale_date, 'YYYY-MM') as year_month, sum(sales_dollars) as dollars
    from marts.fct_sales
    group by 1
)
select
    year_month,
    round(dollars / 1e6, 2) as sales_m,
    round(100.0 * (dollars - lag(dollars) over w) / lag(dollars) over w, 1) as mom_change_pct,
    round(avg(dollars) over (w rows between 2 preceding and current row) / 1e6, 2) as moving_avg_3m_m,
    round(sum(dollars) over (w rows unbounded preceding) / 1e6, 1) as running_total_m
from monthly
window w as (order by year_month)
order by year_month;
