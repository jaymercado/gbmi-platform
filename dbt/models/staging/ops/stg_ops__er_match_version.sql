{#-
    The registry of match versions as ClickHouse reads it: the view ops.v_er_match_version of
    the operational database (week 4 plan 3.3). The model holds no rows of its own; each query
    reads the registry at that moment. Every column of a view in PostgreSQL arrives as
    Nullable. The registry gives each row a version and a state, so both lose the Nullable.
-#}
select
    assumeNotNull(match_version) as match_version,
    alias_snapshot_id,
    assumeNotNull(state) as state,
    review_threshold,
    text_normalisation_version,
    er_normalisation_version,
    er_logic_version,
    created_at,
    published_at,
    retired_at,
    run_id,
    pipeline_version,
    inputs
from {{ ops_table('v_er_match_version') }}
