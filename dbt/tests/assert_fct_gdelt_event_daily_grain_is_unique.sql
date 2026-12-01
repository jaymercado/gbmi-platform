{#-
    The declared grain of fct_gdelt_event_daily holds: no combination of day, country, root
    code and actor type appears twice, in the partitions of the run (week 4 plan 3.3). A build
    without a list tests every month.
-#}
{{ config(tags=['news']) }}

select
    date,
    action_geo_country_code,
    event_root_code,
    actor1_type1_code,
    count() as occurrences
from {{ ref('fct_gdelt_event_daily') }}
where {{ requested_partitions_filter('toYYYYMM(date)', 'fct_gdelt_event_daily') }}
group by
    date,
    action_geo_country_code,
    event_root_code,
    actor1_type1_code
having occurrences > 1
