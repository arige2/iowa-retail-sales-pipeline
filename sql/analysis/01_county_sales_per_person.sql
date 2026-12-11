-- Q1 Regional sales: which counties spend the most per person, and how do they rank?
with county_totals as (
    select c.county_name, c.population, sum(f.sales_dollars) as sales_dollars
    from marts.fct_sales f
    join marts.dim_county c using (county_fips)
    where c.population is not null
    group by c.county_name, c.population
)
select
    county_name,
    population,
    round(sales_dollars)                                      as sales_dollars,
    round(sales_dollars / population, 2)                      as dollars_per_person,
    rank() over (order by sales_dollars / population desc)    as per_person_rank,
    rank() over (order by sales_dollars desc)                 as total_sales_rank,
    ntile(4) over (order by sales_dollars / population desc)  as quartile
from county_totals
order by per_person_rank
limit 10;
