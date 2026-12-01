{#-
    The publications of entity resolution as ClickHouse reads them: the view
    ops.v_er_publication of the operational database, one row for each run which published
    decisions (week 4 plan 3.3).
    The model holds no rows of its own: each query reads the operational database at that
    moment. Every column of a view in PostgreSQL arrives as Nullable; a column which the table
    declares NOT NULL loses the Nullable here, and a time carries the time zone UTC.
-#}
select
    assumeNotNull(publication_id) as publication_id,
    assumeNotNull(match_version) as match_version,
    assumeNotNull(bridge_revision) as bridge_revision,
    assumeNotNull(run_kind) as run_kind,
    decided_unit,
    lake_snapshot_id,
    assumeNotNull(read_through_version_id) as read_through_version_id,
    assumeNotNull(units_read) as units_read,
    assumeNotNull(strings_added) as strings_added,
    assumeNotNull(auto_accept) as auto_accept,
    assumeNotNull(accepted_override) as accepted_override,
    assumeNotNull(rejected_negative) as rejected_negative,
    assumeNotNull(rejected_override) as rejected_override,
    assumeNotNull(needs_review) as needs_review,
    assumeNotNull(unmatched) as unmatched,
    detail,
    toTimeZone(assumeNotNull(published_at), 'UTC') as published_at,
    run_id,
    assumeNotNull(pipeline_version) as pipeline_version
from {{ ops_table('v_er_publication') }}
