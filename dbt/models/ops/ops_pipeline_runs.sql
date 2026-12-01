{#-
    The runs of each entry point for each UTC day (blueprint 7.6): how many runs started, how
    many ended with success and how many failed, and how long a run took. The day is the UTC
    day on which a run started. Rebuilt in full from the record of the runs on every build.
-#}
{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by='(entry_point, run_date)'
) }}

select
    entry_point,
    toDate(started_at, 'UTC') as run_date,
    toUInt32(count()) as runs,
    toUInt32(countIf(status = 'success')) as succeeded,
    toUInt32(countIf(status = 'failed')) as failed,
    toUInt32(medianExact(duration_ms)) as median_duration_ms,
    toUInt32(max(duration_ms)) as max_duration_ms,
    toInt64(sum(coalesce(row_count, 0))) as row_count,
    max(started_at) as last_started_at,
    argMax(status, started_at) as last_status,
    now64(3, 'UTC') as _built_at,
    '{{ invocation_id }}' as _dbt_invocation_id
from {{ ref('stg_ops__pipeline_run') }}
group by
    entry_point,
    run_date
