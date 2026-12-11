-- One row per store with its most recent name and location (SCD type 1: latest wins).
with ranked as (
    select
        store_no, store_name, store_city, store_zip, county_fips, sale_date,
        row_number() over (partition by store_no order by sale_date desc, invoice_id desc) as rn
    from {{ ref('stg_sales') }}
),
activity as (
    select store_no, min(sale_date) as first_sale_date, max(sale_date) as last_sale_date,
           count(distinct store_name) as name_versions
    from {{ ref('stg_sales') }}
    group by store_no
)
select r.store_no, r.store_name, r.store_city, r.store_zip, r.county_fips,
       a.first_sale_date, a.last_sale_date, a.name_versions
from ranked r
join activity a using (store_no)
where r.rn = 1
