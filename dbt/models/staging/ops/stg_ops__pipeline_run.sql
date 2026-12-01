{#-
    The record of the runs as ClickHouse reads it: the view ops.v_pipeline_run of the
    operational database, one row for each run of an entry point (blueprint 7.3).
    The model holds no rows of its own: each query reads the operational database at that
    moment. Every column of a view in PostgreSQL arrives as Nullable; a column which the table
    declares NOT NULL loses the Nullable here, and a time carries the time zone UTC.
-#}
select
    assumeNotNull(pipeline_run_id) as pipeline_run_id,
    assumeNotNull(entry_point) as entry_point,
    dag_id,
    task_id,
    run_id,
    try_number,
    toTimeZone(as_of, 'UTC') as as_of,
    toTimeZone(assumeNotNull(started_at), 'UTC') as started_at,
    toTimeZone(assumeNotNull(ended_at), 'UTC') as ended_at,
    assumeNotNull(duration_ms) as duration_ms,
    assumeNotNull(status) as status,
    row_count,
    byte_count,
    assumeNotNull(pipeline_version) as pipeline_version,
    error,
    detail
from {{ ops_table('v_pipeline_run') }}
