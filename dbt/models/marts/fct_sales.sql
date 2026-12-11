-- Gold fact: one row per invoice line.
select
    sale_id,
    invoice_id,
    item_no,
    sale_date,
    store_no,
    county_fips,
    sales_bottles,
    sales_dollars,
    sales_liters,
    state_bottle_cost,
    state_bottle_retail,
    case when not price_missing
         then round(sales_bottles * (state_bottle_retail - state_bottle_cost), 2)
    end                                  as gross_profit,
    is_return,
    price_missing,
    dollars_mismatch,
    county_was_filled
from {{ ref('stg_sales') }}
