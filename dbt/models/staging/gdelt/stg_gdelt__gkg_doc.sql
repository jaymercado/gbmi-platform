{#-
    One row per article of the GDELT Global Knowledge Graph, as silver holds it: renamed and
    cast, nothing else. slot_date becomes a Date (Iceberg dates arrive as Date32), which keeps
    the partition names of the marts readable and the column two bytes wide.
-#}
select
    gkg_record_id,
    toDate(slot_date) as slot_date,
    slot_hour,
    slot_ts,
    doc_date,
    source_collection_identifier,
    source_common_name,
    document_url,
    page_title,
    story_id,
    tone,
    positive_score,
    negative_score,
    polarity,
    activity_reference_density,
    self_group_reference_density,
    word_count,
    themes,
    countries,
    org_count,
    is_translated,
    _source_file,
    _source_md5,
    _slot_ts,
    _ingested_at,
    _run_id,
    _pipeline_version
from {{ source('lake', 'gdelt_gkg_doc') }}
