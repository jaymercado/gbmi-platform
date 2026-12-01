{#-
    One row per organisation string and article (blueprint 7.6): which string an article
    names, with the story, the source, the tone and the theme flags of the article.

    The order starts with the string: a join from the bridge and a filter on a company start
    from an organisation string. Partition-replaced by day, like fct_news_document: a run
    rebuilds exactly the days which the run names for the model.
-#}
{{ config(
    materialized='partition_replace',
    partition_by='slot_date',
    order_by='(org_string_id, slot_date, gkg_record_id)',
    engine='MergeTree()'
) }}

select
    org_string_id,
    slot_date,
    gkg_record_id,
    story_id,
    source,
    tone,
    mention_count,
    has_bankruptcy_theme,
    has_ipo_theme,
    has_earnings_report_theme,
    has_outlook_cut_theme,
    has_venture_capital_theme,
    has_strike_theme,
    has_unemployment_theme,
    {{ mart_provenance('gdelt_gkg_org') }}
from {{ ref('int_news__org_mentions') }}
where {{ requested_partitions_filter('slot_date') }}
