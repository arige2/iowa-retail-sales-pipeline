-- Silver: clean sales lines.
-- Fills a missing county from the county the same store uses on its other rows.
-- Stores that never have a county are mapped to '00000' (Unknown).
with sales as (
    select * from {{ source('raw', 'iowa_sales') }}
),

store_county as (
    select
        store_no,
        mode() within group (order by county_fips_code) as usual_county_fips
    from sales
    where county_fips_code is not null
    group by store_no
)

select
    s.invoice_id,
    s.item_no,
    s.invoice_id || '-' || s.item_no                                   as sale_id,
    s.ordered_on                                                        as sale_date,
    s.month,
    s.store_no,
    upper(trim(s.store_name))                                           as store_name,
    upper(trim(s.store_city))                                           as store_city,
    left(s.store_zip_code, 5)                                           as store_zip,
    coalesce(s.county_fips_code, sc.usual_county_fips, '00000')         as county_fips,
    s.county_fips_code is null                                          as county_was_filled,
    s.category_code,
    upper(trim(s.category_name))                                        as category_name,
    s.vendor_number,
    upper(trim(s.vendor_name))                                          as vendor_name,
    upper(trim(s.im_desc))                                              as item_name,
    s.pack,
    s.bottle_volume_ml,
    s.state_bottle_cost,
    s.state_bottle_retail,
    s.sales_bottles,
    s.sales_dollars,
    s.sales_liters,
    s.is_return,
    s.flag_missing_price                                                as price_missing,
    s.flag_dollars_mismatch                                             as dollars_mismatch
from sales s
left join store_county sc on sc.store_no = s.store_no
