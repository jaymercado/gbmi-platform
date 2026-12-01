{#-
    One row per organisation string and article: an organisation row of the Global Knowledge
    Graph with the story, the source, the tone and the theme flags of the article of the row
    (week 4 plan 3.3).

    Both sides of the join carry the day, so a filter on the day of the result reaches both
    lake tables. An organisation row without the article of the row gives no row here; the
    plan step of a mart build compares the two lake tables for each day before a build.
-#}
select
    mentions.org_string_id,
    mentions.slot_date,
    mentions.gkg_record_id,
    documents.story_id,
    documents.source,
    documents.tone,
    mentions.mention_count,
    documents.has_bankruptcy_theme,
    documents.has_ipo_theme,
    documents.has_earnings_report_theme,
    documents.has_outlook_cut_theme,
    documents.has_venture_capital_theme,
    documents.has_strike_theme,
    documents.has_unemployment_theme
from {{ ref('stg_gdelt__gkg_org') }} as mentions
inner join {{ ref('int_news__documents') }} as documents
    on
        mentions.slot_date = documents.slot_date
        and mentions.gkg_record_id = documents.gkg_record_id
