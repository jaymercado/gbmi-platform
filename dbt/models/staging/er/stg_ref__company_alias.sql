{#-
    One row per alias of a company in one alias snapshot, as the lake holds the alias
    dictionary: renamed and cast, nothing else. The two provenance columns of a source file
    are left out: an alias is derived from silver tables and from a seed, so both are always
    NULL.
-#}
select
    alias_snapshot_id,
    alias_norm,
    cik,
    alias_type,
    alias_raw,
    alias_kind,
    source,
    is_ambiguous,
    ambiguity_reasons,
    valid_from,
    valid_to,
    _ingested_at,
    _run_id,
    _pipeline_version
from {{ source('lake', 'ref_company_alias') }}
