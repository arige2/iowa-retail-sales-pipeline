select
    county_fips,
    day          as weather_date,
    temp_max_c,
    precip_mm,
    snow_cm,
    coalesce(snow_cm, 0) >= 1    as is_snow_day,
    coalesce(precip_mm, 0) >= 5  as is_rain_day
from {{ source('raw', 'weather_daily') }}
