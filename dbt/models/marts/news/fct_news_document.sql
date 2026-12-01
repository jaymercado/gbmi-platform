{#-
    One row per article of the GDELT Global Knowledge Graph: the attributes of an article,
    stored once (week 4 plan 3.3, difference D53 from the blueprint).

    The day is the slot date: the UTC day on which GDELT published the article (blueprint
    7.11). Partition-replaced by day (blueprint 7.7): a run rebuilds exactly the days which the
    run names for the model, and the first build of a run with a list holds the listed days
    only. The provenance columns say which Iceberg snapshot and which dbt run a partition came
    from (blueprint 7.12).
-#}
{{ config(
    materialized='partition_replace',
    partition_by='slot_date',
    order_by='(slot_date, story_id, gkg_record_id)',
    engine='MergeTree()'
) }}

select
    slot_date,
    story_id,
    gkg_record_id,
    slot_ts,
    source,
    title,
    url,
    tone,
    word_count,
    has_bankruptcy_theme,
    has_ipo_theme,
    has_earnings_report_theme,
    has_outlook_cut_theme,
    has_venture_capital_theme,
    has_strike_theme,
    has_unemployment_theme,
    {{ mart_provenance('gdelt_gkg_doc') }}
from {{ ref('int_news__documents') }}
where {{ requested_partitions_filter('slot_date') }}
