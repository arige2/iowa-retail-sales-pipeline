-- Fails unless all 99 Iowa counties are present with a population.
select count(*) as counties_with_population
from {{ ref('dim_county') }}
where county_fips <> '00000' and population is not null
having count(*) <> 99
