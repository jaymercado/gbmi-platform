{#-
    One row per article and normalised organisation string, as silver holds it: renamed and
    cast, nothing else. slot_date becomes a Date, as in stg_gdelt__gkg_doc.
-#}
select
    gkg_record_id,
    org_string_id,
    toDate(slot_date) as slot_date,
    slot_hour,
    slot_ts,
    org_string_raw,
    org_string_norm,
    first_offset,
    mention_count,
    _source_file,
    _source_md5,
    _slot_ts,
    _ingested_at,
    _run_id,
    _pipeline_version
from {{ source('lake', 'gdelt_gkg_org') }}
