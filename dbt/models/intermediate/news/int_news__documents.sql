{#-
    One row per article with the attributes which the news marts use (week 4 plan 3.3).

    A mart holds no list column. The seven flags say whether the article carries one of the
    seven theme codes of the GKG theme list which name a business event (blueprint 4.2). A flag
    compares whole codes: the code ECON_BANKRUPTCY sets the first flag, and a longer code which
    holds the same letters does not.
-#}
select
    slot_date,
    gkg_record_id,
    story_id,
    toDateTime(slot_ts, 'UTC') as slot_ts,
    coalesce(source_common_name, '') as source,
    page_title as title,
    document_url as url,
    tone,
    word_count,
    cast(has(themes, 'ECON_BANKRUPTCY') as Bool) as has_bankruptcy_theme,
    cast(has(themes, 'ECON_IPO') as Bool) as has_ipo_theme,
    cast(has(themes, 'ECON_EARNINGSREPORT') as Bool) as has_earnings_report_theme,
    cast(has(themes, 'ECON_CUTOUTLOOK') as Bool) as has_outlook_cut_theme,
    cast(has(themes, 'WB_383_ANGEL_AND_VENTURE_CAPITAL') as Bool) as has_venture_capital_theme,
    cast(has(themes, 'STRIKE') as Bool) as has_strike_theme,
    cast(has(themes, 'UNEMPLOYMENT') as Bool) as has_unemployment_theme
from {{ ref('stg_gdelt__gkg_doc') }}
