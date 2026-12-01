{#-
    The articles of fct_company_news_daily equal a direct count over the mentions and the
    bridge, for each company and day of the partitions of the run (week 4 plan, WP-07): an
    aggregate which was built from another state of the bridge than the bridge of today, or
    which lost a company, fails here.
-#}
{{ config(tags=['news']) }}

with direct as (
    select
        bridge.cik,
        mentions.slot_date as date,
        toUInt32(uniqExact(mentions.gkg_record_id)) as documents
    from {{ ref('fct_news_org_mention') }} as mentions
    inner join {{ ref('bridge_org_company') }} as bridge
        on mentions.org_string_id = bridge.org_string_id
    where {{ requested_partitions_filter('toYYYYMM(mentions.slot_date)', 'fct_company_news_daily') }}
    group by
        bridge.cik,
        mentions.slot_date
),

built as (
    select
        cik,
        date,
        documents
    from {{ ref('fct_company_news_daily') }}
    where {{ requested_partitions_filter('toYYYYMM(date)', 'fct_company_news_daily') }}
)

-- A side without a row gives zero articles, and a row of either side has one article or more.
select
    if(direct.documents > 0, direct.cik, built.cik) as cik,
    if(direct.documents > 0, direct.date, built.date) as date,
    direct.documents as direct_documents,
    built.documents as built_documents
from direct
full outer join built
    on
        direct.cik = built.cik
        and direct.date = built.date
where direct.documents != built.documents
