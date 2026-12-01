{#-
    The sources of the news: one row for each source name of the articles, with the first day,
    the last day and the number of articles (blueprint 7.6). For a web source the name is the
    domain of the page. Rebuilt in full from fct_news_document on every run.
-#}
{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by='source'
) }}

select
    source,
    min(slot_date) as first_seen_date,
    max(slot_date) as last_seen_date,
    toUInt64(count()) as documents,
    {{ mart_provenance('gdelt_gkg_doc') }}
from {{ ref('fct_news_document') }}
group by source
