{#-
    The results of the quality gates for each check and UTC day (blueprint 5.7 and 7.6): how
    many results a check wrote on the day, by status. The day is the UTC day on which a result
    was written. Rebuilt in full from the results on every build.
-#}
{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by='(gate, check_name, result_date)'
) }}

select
    gate,
    check_name,
    toDate(created_at, 'UTC') as result_date,
    toUInt32(count()) as results,
    toUInt32(countIf(status = 'passed')) as passed,
    toUInt32(countIf(status = 'failed')) as failed,
    toUInt32(countIf(status = 'skipped')) as skipped,
    toUInt32(countIf(status = 'accepted')) as accepted,
    max(created_at) as last_result_at,
    argMax(status, created_at) as last_status,
    now64(3, 'UTC') as _built_at,
    '{{ invocation_id }}' as _dbt_invocation_id
from {{ ref('stg_ops__dq_result') }}
group by
    gate,
    check_name,
    result_date
