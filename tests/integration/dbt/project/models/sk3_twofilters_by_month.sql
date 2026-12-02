{#- A model which reads its input twice, each time with the list of the run: the materialisation
    writes one partition into both filters of a statement (week 4 plan 3.5, change C67). -#}
{{ config(
    materialized='partition_replace',
    partition_by='toYYYYMM(slot_date)',
    order_by='(slot_date, category)'
) }}

with totals as (
    select
        slot_date,
        category,
        count() as events,
        sum(amount) as amount
    from {{ source('sk3', 'source_events') }}
    where {{ requested_partitions_filter('toYYYYMM(slot_date)') }}
    group by
        slot_date,
        category
),

newest as (
    select
        slot_date,
        category,
        max(id) as max_id
    from {{ source('sk3', 'source_events') }}
    where {{ requested_partitions_filter('toYYYYMM(slot_date)') }}
    group by
        slot_date,
        category
)

select
    totals.slot_date,
    totals.category,
    totals.events,
    totals.amount,
    newest.max_id
from totals
inner join newest
    on
        totals.slot_date = newest.slot_date
        and totals.category = newest.category
