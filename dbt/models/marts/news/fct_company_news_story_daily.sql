{#-
    The stories of a company for each UTC day (week 4 plan 3.3, difference D54): one row for
    each story which names the company on the day, with the title, the link and the source of
    the earliest article of the story. Use case UC-1 reads recent stories with their links from
    here; syndicated copies of one text are one story.

    The earliest article is the article with the earliest slot; the smaller identifier decides
    between two articles of one slot. Partition-replaced by month, like fct_company_news_daily.
-#}
{{ config(
    materialized='partition_replace',
    partition_by='toYYYYMM(date)',
    order_by='(cik, date, story_id)',
    engine='MergeTree()'
) }}

with mentions as (
    select
        cik,
        slot_date,
        gkg_record_id,
        story_id,
        source,
        tone
    from {{ ref('int_news__company_mentions') }}
    where {{ requested_partitions_filter('toYYYYMM(slot_date)') }}
),

-- The name is not "documents": ClickHouse reads an alias of the same SELECT before a table name,
-- and the count below has the alias documents.
articles as (
    select
        slot_date,
        gkg_record_id,
        slot_ts,
        title,
        url
    from {{ ref('fct_news_document') }}
    where {{ requested_partitions_filter('toYYYYMM(slot_date)') }}
),

stories as (
    -- The day comes from the left table of the join: ClickHouse gives a column of the right
    -- table the name mentions.slot_date when the left table has a column of the same name.
    select
        mentions.cik,
        articles.slot_date,
        mentions.story_id,
        argMin(
            tuple(articles.title, articles.url, mentions.source, articles.slot_ts),
            (articles.slot_ts, mentions.gkg_record_id)
        ) as earliest,
        count() as documents,
        uniqExact(mentions.source) as sources,
        {{ mean_of('mentions.tone') }} as mean_tone
    from articles
    inner join mentions
        on
            articles.slot_date = mentions.slot_date
            and articles.gkg_record_id = mentions.gkg_record_id
    group by
        mentions.cik,
        articles.slot_date,
        mentions.story_id
)

select
    cik,
    slot_date as date,
    story_id,
    tupleElement(earliest, 1) as title,
    tupleElement(earliest, 2) as url,
    tupleElement(earliest, 3) as source,
    tupleElement(earliest, 4) as first_slot_ts,
    toUInt32(documents) as documents,
    toUInt32(sources) as sources,
    mean_tone,
    -- A scalar subquery gives a Nullable type; an empty bridge gives the revision 0 and no version.
    coalesce((select max(bridge.bridge_revision) from {{ ref('bridge_org_company') }} as bridge), 0) as bridge_revision,
    coalesce((select any(bridge.match_version) from {{ ref('bridge_org_company') }} as bridge), '') as _match_version,
    {{ mart_provenance('gdelt_gkg_org') }}
from stories
