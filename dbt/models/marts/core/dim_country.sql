{#-
    The countries of GDELT: one row for each FIPS 10-4 country code of the seed fips_country
    (week 4 plan 3.3, difference D55). The code of GDELT is not the ISO code: CH is China and
    SZ is Switzerland, so a chart shows the name of this dimension, never the bare code. The
    model reads no silver table: the snapshot of the provenance columns is 0.
-#}
{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by='country_code'
) }}

select
    country_code,
    country_name,
    {{ mart_provenance(none) }}
from {{ ref('fips_country') }}
