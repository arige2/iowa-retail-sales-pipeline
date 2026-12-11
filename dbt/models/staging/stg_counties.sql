select
    county_fips,
    upper(county_name)  as county_name,
    latitude,
    longitude,
    population,
    pop_year
from {{ source('raw', 'county_ref') }}
