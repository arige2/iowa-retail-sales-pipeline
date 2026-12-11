-- Fails if the gold fact table does not have exactly as many rows and dollars as raw.
select r.n as raw_rows, f.n as fact_rows, r.d as raw_dollars, f.d as fact_dollars
from (select count(*) n, sum(sales_dollars) d from {{ source('raw', 'iowa_sales') }}) r,
     (select count(*) n, sum(sales_dollars) d from {{ ref('fct_sales') }}) f
where r.n <> f.n or r.d <> f.d
