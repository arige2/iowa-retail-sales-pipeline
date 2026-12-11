-- Q3 Regional taste: the #1 category in each of the 10 biggest counties, and its share of that county's sales.
with county_cat as (
    select c.county_name, p.category_name, sum(f.sales_dollars) as dollars
    from marts.fct_sales f
    join marts.dim_county c using (county_fips)
    join marts.dim_product p using (item_no)
    group by c.county_name, p.category_name
),
ranked as (
    select
        county_name,
        category_name,
        dollars,
        round(100.0 * dollars / sum(dollars) over (partition by county_name), 1) as share_pct,
        row_number() over (partition by county_name order by dollars desc)      as cat_rank,
        sum(dollars) over (partition by county_name)                             as county_total
    from county_cat
)
select county_name, category_name as top_category, round(dollars) as dollars, share_pct
from ranked
where cat_rank = 1
order by county_total desc
limit 10;
