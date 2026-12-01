{#-
    The CAMEO event codes: one row for each code of the seed cameo_event_code, with the base
    code and the root code of the code (blueprint 7.6). A root code has two digits, a base code
    three; a code of four digits lies below its base code. GDELT codes each event with the code,
    the base code and the root code, so a mart of events joins on either. The model reads no
    silver table: the snapshot of the provenance columns is 0.
-#}
{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by='event_code'
) }}

with roots as (
    select
        event_code,
        description
    from {{ ref('cameo_event_code') }}
    where length(event_code) = 2
)

select
    codes.event_code,
    if(length(codes.event_code) >= 3, substring(codes.event_code, 1, 3), codes.event_code) as event_base_code,
    substring(codes.event_code, 1, 2) as event_root_code,
    codes.description,
    roots.description as root_description,
    cast(length(codes.event_code) = 2 as Bool) as is_root_code,
    {{ mart_provenance(none) }}
from {{ ref('cameo_event_code') }} as codes
inner join roots
    on substring(codes.event_code, 1, 2) = roots.event_code
