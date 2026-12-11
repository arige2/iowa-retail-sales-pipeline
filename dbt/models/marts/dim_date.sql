-- One row per calendar day in the project range.
select
    d::date                                   as date_day,
    extract(year from d)::int                 as year,
    extract(quarter from d)::int              as quarter,
    extract(month from d)::int                as month_num,
    to_char(d, 'YYYY-MM')                     as year_month,
    to_char(d, 'Mon')                         as month_name,
    extract(isodow from d)::int               as day_of_week,
    to_char(d, 'Dy')                          as day_name,
    extract(isodow from d) in (6, 7)          as is_weekend,
    date_trunc('week', d)::date               as week_start
from generate_series('2024-08-01'::date, '2026-03-31'::date, interval '1 day') as d
