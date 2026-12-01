{#-
    The results of the quality gates as ClickHouse reads them: the view ops.v_dq_result of the
    operational database, one row for each check of a run (blueprint 5.7 and 7.3).
    The model holds no rows of its own: each query reads the operational database at that
    moment. Every column of a view in PostgreSQL arrives as Nullable; a column which the table
    declares NOT NULL loses the Nullable here, and a time carries the time zone UTC.
-#}
select
    assumeNotNull(dq_result_id) as dq_result_id,
    assumeNotNull(gate) as gate,
    assumeNotNull(check_name) as check_name,
    assumeNotNull(status) as status,
    observed_value,
    threshold,
    source,
    feed,
    table_name,
    unit,
    run_id,
    detail,
    toTimeZone(assumeNotNull(created_at), 'UTC') as created_at
from {{ ops_table('v_dq_result') }}
