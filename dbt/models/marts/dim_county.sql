select county_fips, county_name, latitude, longitude, population, pop_year
from {{ ref('stg_counties') }}
union all
select '00000', 'UNKNOWN', null, null, null, null
