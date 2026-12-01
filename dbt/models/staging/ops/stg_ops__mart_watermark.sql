{#-
    The watermarks of the mart partitions as ClickHouse reads them: the view
    ops.v_mart_watermark of the operational database, one row for each partition of a model
    with the newest recorded build (blueprint 7.7; week 4 plan 3.3).
    The model holds no rows of its own: each query reads the operational database at that
    moment. Every column of a view in PostgreSQL arrives as Nullable; a column which the table
    declares NOT NULL loses the Nullable here, and a time carries the time zone UTC.
-#}
select
    assumeNotNull(model) as model,
    assumeNotNull(partition_id) as partition_id,
    assumeNotNull(silver_tables) as silver_tables,
    silver_partition_version_id,
    match_version,
    bridge_revision,
    other_inputs,
    silver_snapshot_ids,
    assumeNotNull(row_count) as row_count,
    assumeNotNull(content_digest) as content_digest,
    toTimeZone(assumeNotNull(built_at), 'UTC') as built_at,
    assumeNotNull(mart_build_id) as mart_build_id,
    run_id,
    assumeNotNull(pipeline_version) as pipeline_version
from {{ ops_table('v_mart_watermark') }}
