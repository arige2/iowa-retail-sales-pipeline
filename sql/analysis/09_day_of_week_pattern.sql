select
    d.day_of_week,
    d.day_name,
    count(distinct f.sale_date) as days,
    round(sum(f.sales_dollars) / count(distinct f.sale_date)) as avg_dollars_per_day,
    count(distinct f.invoice_id) / count(distinct f.sale_date) as avg_invoices_per_day,
    round(100.0 * sum(f.sales_dollars) / sum(sum(f.sales_dollars)) over (), 1) as share_of_sales_pct
from marts.fct_sales f
join marts.dim_date d on d.date_day = f.sale_date
group by d.day_of_week, d.day_name
order by d.day_of_week;
