{#-
    News of an industry for each UTC day (blueprint 7.6): stories, articles, companies mentioned
    and the mean tone, by the SIC code of the companies which the articles name.

    The SIC code is the code of the current row of a company (week 4 plan, difference D71): the
    validity rows of dim_company start with the first snapshot, so a join on the day of the
    news would find no industry for older news. A company without a SIC code counts under the
    empty code, which dim_industry shows as "Not classified". An article which names two
    companies of one industry counts once for the industry.

    Partition-replaced by month, like fct_company_news_daily.
-#}
{{ config(
    materialized='partition_replace',
    partition_by='toYYYYMM(date)',
    order_by='(sic, date)',
    engine='MergeTree()'
) }}

with companies as (
    select
        cik,
        coalesce(sic, '') as sic
    from {{ ref('dim_company') }}
    where is_current
),

industry_documents as (
    select
        companies.sic,
        mentions.slot_date,
        mentions.gkg_record_id,
        any(mentions.story_id) as story_id,
        any(mentions.tone) as tone,
        groupUniqArray(mentions.cik) as ciks
    from {{ ref('int_news__company_mentions') }} as mentions
    inner join companies
        on mentions.cik = companies.cik
    where {{ requested_partitions_filter('toYYYYMM(mentions.slot_date)') }}
    group by
        companies.sic,
        mentions.slot_date,
        mentions.gkg_record_id
)

select
    sic,
    slot_date as date,
    toUInt32(uniqExact(story_id)) as stories,
    toUInt32(count()) as documents,
    toUInt32(length(groupUniqArrayArray(ciks))) as companies_mentioned,
    {{ mean_of('tone') }} as mean_tone,
    -- A scalar subquery gives a Nullable type; an empty bridge gives the revision 0 and no version.
    coalesce((select max(bridge.bridge_revision) from {{ ref('bridge_org_company') }} as bridge), 0) as bridge_revision,
    coalesce((select any(bridge.match_version) from {{ ref('bridge_org_company') }} as bridge), '') as _match_version,
    {{ mart_provenance('gdelt_gkg_org') }}
from industry_documents
group by
    sic,
    slot_date
