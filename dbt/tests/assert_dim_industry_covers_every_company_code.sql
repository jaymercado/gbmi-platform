{#-
    Every current company finds the row of its SIC code in the industry dimension: the row of
    the code, or the row with the empty code for a company without one (week 4 plan 3.3).
-#}
select
    companies.cik,
    companies.sic
from {{ ref('dim_company') }} as companies
where
    companies.is_current
    and coalesce(companies.sic, '') not in (
        select industries.sic
        from {{ ref('dim_industry') }} as industries
    )
