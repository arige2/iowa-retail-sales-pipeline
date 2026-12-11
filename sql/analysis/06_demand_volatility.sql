with weekly as (
    select p.category_name, date_trunc('week', f.sale_date) as week, sum(f.sales_bottles) as bottles
    from marts.fct_sales f
    join marts.dim_product p using (item_no)
    group by 1, 2
)
select
    category_name,
    count(*) as weeks,
    round(avg(bottles)) as avg_weekly_bottles,
    round(stddev(bottles)) as stddev_bottles,
    round(stddev(bottles) / nullif(avg(bottles), 0), 2) as coeff_of_variation
from weekly
group by category_name
having avg(bottles) >= 1000
order by coeff_of_variation desc
limit 10;
