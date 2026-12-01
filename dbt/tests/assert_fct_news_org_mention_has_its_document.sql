{#-
    Every mention has the article of the mention in fct_news_document, in the partitions of the
    run of fct_news_org_mention (week 4 plan 3.3). A run which built a day of the mentions and
    not the same day of the articles fails here.
-#}
{{ config(tags=['news']) }}

select
    mentions.slot_date,
    mentions.gkg_record_id
from {{ ref('fct_news_org_mention') }} as mentions
where
    {{ requested_partitions_filter('mentions.slot_date', 'fct_news_org_mention') }}
    and (mentions.slot_date, mentions.gkg_record_id) not in (
        select
            documents.slot_date,
            documents.gkg_record_id
        from {{ ref('fct_news_document') }} as documents
        where {{ requested_partitions_filter('documents.slot_date', 'fct_news_org_mention') }}
    )
