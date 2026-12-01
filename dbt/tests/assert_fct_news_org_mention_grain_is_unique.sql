{#-
    One row for each organisation string and article, in the partitions of the run (week 4
    plan 3.3). The key columns are no Nullable columns, so no key holds a NULL.
-#}
{{ config(tags=['news']) }}

select
    org_string_id,
    gkg_record_id,
    count() as row_count
from {{ ref('fct_news_org_mention') }}
where {{ requested_partitions_filter('slot_date', 'fct_news_org_mention') }}
group by
    org_string_id,
    gkg_record_id
having row_count > 1
