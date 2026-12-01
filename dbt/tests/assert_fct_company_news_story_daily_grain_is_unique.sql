{#-
    The declared grain of fct_company_news_story_daily holds in the partitions of the run (week 4 plan 3.3): no
    combination of cik, date and story_id appears twice. A build without a list tests every month.
-#}
{{ config(tags=['news']) }}

select
    cik,
    date,
    story_id,
    count() as row_count
from {{ ref('fct_company_news_story_daily') }}
where {{ requested_partitions_filter('toYYYYMM(date)', 'fct_company_news_story_daily') }}
group by
    cik,
    date,
    story_id
having row_count > 1
