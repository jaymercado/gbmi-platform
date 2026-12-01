{#-
    Every company of the bridge has a current row in the company dimension: a news aggregate
    joins the current row of a company (week 4 plan 3.3). The test reads a model of the group
    news and a model of the group core, and belongs to the group news.
-#}
{{ config(tags=['news']) }}

select
    bridge.org_string_id,
    bridge.cik
from {{ ref('bridge_org_company') }} as bridge
where
    bridge.cik not in (
        select companies.cik
        from {{ ref('dim_company') }} as companies
        where companies.is_current
    )
