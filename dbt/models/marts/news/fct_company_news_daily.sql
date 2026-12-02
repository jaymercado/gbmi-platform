{#-
    News of a company for each UTC day (blueprint 7.6): stories, articles, sources and the mean
    tone of the articles which name the company through the bridge.

    A story is counted with the exact number of distinct story identifiers; a story which runs
    on two days counts on each day. The mean tone is the mean over the articles: an article
    counts once, however often it names the company. completeness_pct is the completeness of
    the GKG feed of the day from the ledger, so a reader sees whether a low count is a quiet
    day or a day with missing files.

    Partition-replaced by month: a run rebuilds the months which the run names for the model.
    bridge_revision and _match_version say which state of the bridge the rows came from.
-#}
{{ config(
    materialized='partition_replace',
    partition_by='toYYYYMM(date)',
    order_by='(cik, date)',
    engine='MergeTree()'
) }}

with daily as (
    select
        cik,
        slot_date as date,
        uniqExact(story_id) as stories,
        count() as documents,
        uniqExact(source) as sources,
        {{ mean_of('tone') }} as mean_tone
    from {{ ref('int_news__company_mentions') }}
    where {{ requested_partitions_filter('toYYYYMM(slot_date)') }}
    group by
        cik,
        slot_date
),

feed_days as (
    select
        slot_date,
        completeness,
        calendar_slots
    from {{ ref('ops_slot_status_daily') }}
    where
        source = 'gdelt'
        and feed = 'gkg'
)

select
    daily.cik,
    daily.date,
    toUInt32(daily.stories) as stories,
    toUInt32(daily.documents) as documents,
    toUInt32(daily.sources) as sources,
    daily.mean_tone,
    -- A day without a row in the ledger has no completeness: the join gives zero calendar slots.
    if(feed_days.calendar_slots > 0, round(100 * feed_days.completeness, 2), null) as completeness_pct,
    -- A scalar subquery gives a Nullable type; an empty bridge gives the revision 0 and no version.
    coalesce((select max(bridge.bridge_revision) from {{ ref('bridge_org_company') }} as bridge), 0) as bridge_revision,
    coalesce((select any(bridge.match_version) from {{ ref('bridge_org_company') }} as bridge), '') as _match_version,
    {{ mart_provenance('gdelt_gkg_org') }}
from daily
left join feed_days
    on daily.date = feed_days.slot_date
