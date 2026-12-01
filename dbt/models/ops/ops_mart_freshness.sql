{#-
    The age of each mart (week 4 plan 3.3): one row for each model with a watermark, with the
    newest partition, the time of the newest recorded build and the rows of the recorded
    partitions. A dashboard subtracts last_built_at from the time of the reading. A model has
    a row after the first recorded build of the mart build. Rebuilt in full on every build.
-#}
{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by='model'
) }}

select
    model,
    toUInt32(count()) as partitions,
    max(partition_id) as newest_partition,
    argMax(built_at, partition_id) as newest_partition_built_at,
    argMax(partition_id, built_at) as last_built_partition,
    max(built_at) as last_built_at,
    min(built_at) as oldest_built_at,
    toInt64(sum(row_count)) as row_count,
    now64(3, 'UTC') as _built_at,
    '{{ invocation_id }}' as _dbt_invocation_id
from {{ ref('stg_ops__mart_watermark') }}
group by model
