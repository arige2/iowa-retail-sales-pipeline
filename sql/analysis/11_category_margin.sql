select
    p.category_name,
    round(sum(f.sales_dollars)) as sales_dollars,
    round(sum(f.gross_profit)) as gross_profit,
    round(100.0 * sum(f.gross_profit) / nullif(sum(f.sales_dollars), 0), 1) as margin_pct,
    rank() over (order by sum(f.gross_profit) desc) as profit_rank
from marts.fct_sales f
join marts.dim_product p using (item_no)
where not f.price_missing and f.sale_date >= '2025-07-01'
group by p.category_name
having sum(f.sales_dollars) > 500000
order by gross_profit desc
limit 10;
