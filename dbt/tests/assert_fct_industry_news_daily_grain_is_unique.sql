{#-
    The declared grain of fct_industry_news_daily holds in the partitions of the run (week 4 plan 3.3): no
    combination of sic and date appears twice. A build without a list tests every month.
-#}
{{ config(tags=['news']) }}

select
    sic,
    date,
    count() as row_count
from {{ ref('fct_industry_news_daily') }}
where {{ requested_partitions_filter('toYYYYMM(date)', 'fct_industry_news_daily') }}
group by
    sic,
    date
having row_count > 1
