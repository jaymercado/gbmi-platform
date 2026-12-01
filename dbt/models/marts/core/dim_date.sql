{#-
    The date dimension: one row for each calendar day from 2015-01-01, the year in which
    GDELT 2.0 starts, to the end of the year after the build (blueprint 7.6).

    is_weekday is true from Monday to Friday. The platform has no holiday calendar, so the
    dimension has no business-day flag (week 4 plan, difference D76). A week starts on Monday
    and carries the ISO week number. The model reads no silver table: the snapshot of the
    provenance columns is 0.
-#}
{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by='date'
) }}

with days as (
    select toDate('2015-01-01') + toIntervalDay(number) as date
    from numbers(
        toUInt64(dateDiff('day', toDate('2015-01-01'), toStartOfYear(today()) + toIntervalYear(2)))
    )
)

select
    date,
    toYear(date) as year,
    toQuarter(date) as quarter,
    toMonth(date) as month,
    toStartOfMonth(date) as month_start,
    toMonday(date) as week_start,
    toISOYear(date) as iso_year,
    toISOWeek(date) as iso_week,
    toDayOfWeek(date) as day_of_week,
    cast(toDayOfWeek(date) <= 5 as Bool) as is_weekday,
    {{ mart_provenance(none) }}
from days
