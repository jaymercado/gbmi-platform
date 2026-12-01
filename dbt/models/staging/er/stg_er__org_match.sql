{#-
    One row per organisation string and match version, as the lake holds the decisions of the
    cascade: renamed and cast, nothing else. The two provenance columns of a source file are
    left out: a decision is derived from silver tables and from seeds, so both are always NULL.
-#}
select
    match_version,
    org_string_id,
    org_string_norm,
    org_string_raw,
    cik,
    decision,
    method,
    score,
    alias_norm,
    alias_type,
    alias_kind,
    evidence,
    bridge_revision,
    decided_unit,
    decided_at,
    _ingested_at,
    _run_id,
    _pipeline_version
from {{ source('lake', 'er_org_match') }}
