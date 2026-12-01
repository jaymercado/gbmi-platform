{#-
    One row for each article, in the partitions of the run (week 4 plan 3.3): a run of the mart
    build tests the days which the run built, and a build without a list tests every day. The
    key columns are no Nullable columns, so no key holds a NULL.
-#}
{{ config(tags=['news']) }}

select
    gkg_record_id,
    count() as row_count
from {{ ref('fct_news_document') }}
where {{ requested_partitions_filter('slot_date', 'fct_news_document') }}
group by gkg_record_id
having row_count > 1
