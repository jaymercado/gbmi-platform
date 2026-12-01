{#-
    One row per company and article: the articles which name a company through an accepted
    organisation string (week 4 plan 3.3). An article which names two strings of one company,
    for example a brand and the short name, is one row, so a count of the rows counts articles.

    The model reads two marts which a build has written: the mentions by day, and the bridge of
    the published match version. A filter on the day reaches the partitions of the mentions.
-#}
select
    bridge.cik,
    mentions.slot_date,
    mentions.gkg_record_id,
    any(mentions.story_id) as story_id,
    any(mentions.source) as source,
    any(mentions.tone) as tone,
    toUInt32(count()) as strings,
    toUInt32(sum(mentions.mention_count)) as mention_count
from {{ ref('fct_news_org_mention') }} as mentions
inner join {{ ref('bridge_org_company') }} as bridge
    on mentions.org_string_id = bridge.org_string_id
group by
    bridge.cik,
    mentions.slot_date,
    mentions.gkg_record_id
