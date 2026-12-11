-- One row per item with its most recent description, category, vendor and price.
with ranked as (
    select
        item_no, item_name, category_code, category_name, vendor_number, vendor_name,
        bottle_volume_ml, pack, sale_date,
        row_number() over (partition by item_no order by sale_date desc, invoice_id desc) as rn
    from {{ ref('stg_sales') }}
),
latest_price as (
    select distinct on (item_no) item_no, state_bottle_cost, state_bottle_retail
    from {{ ref('stg_sales') }}
    where state_bottle_retail is not null
    order by item_no, sale_date desc
)
select r.item_no, r.item_name, r.category_code, r.category_name, r.vendor_number, r.vendor_name,
       r.bottle_volume_ml, r.pack, p.state_bottle_cost, p.state_bottle_retail
from ranked r
left join latest_price p using (item_no)
where r.rn = 1
