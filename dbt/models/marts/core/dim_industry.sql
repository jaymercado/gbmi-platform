{#-
    The industry dimension: one row for each SIC code (blueprint 7.6; week 4 plan 3.3).

    The seed sic_code gives the title of a code, the seed sic_division the division of the
    first two digits of a code: the major group. Two kinds of rows come from elsewhere:

      a code which a company carries and the seed does not hold - the seed is older than the
      company snapshot, or the SEC gives the code no description. The row takes the
      description of the company data, and is_in_code_list is false;

      one row with an empty code for a company without a SIC code.

    Every current company therefore finds a row: a news aggregate by industry loses no company.
-#}
{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by='sic'
) }}

with listed as (
    select
        sic,
        industry_title,
        nullIf(office, '') as office,
        true as is_in_code_list
    from {{ ref('sic_code') }}
),

carried as (
    select
        sic,
        coalesce(any(sic_description), '') as industry_title,
        cast(null as Nullable(String)) as office,
        false as is_in_code_list
    from {{ ref('dim_company') }}
    where
        is_current
        and sic is not null
        and sic != ''
        and sic not in (select listed.sic from listed)
    group by sic
),

codes as (
    select
        sic,
        industry_title,
        office,
        is_in_code_list
    from listed

    union all

    select
        assumeNotNull(sic) as sic,
        industry_title,
        office,
        is_in_code_list
    from carried

    union all

    select
        '' as sic,
        '' as industry_title,
        cast(null as Nullable(String)) as office,
        false as is_in_code_list
),

major_groups as (
    select
        division,
        division_title,
        arrayJoin(range(toUInt16(first_major_group), toUInt16(last_major_group) + 1)) as major_group_number
    from {{ ref('sic_division') }}
)

select
    codes.sic,
    if(codes.industry_title = '', 'Not classified', codes.industry_title) as industry_title,
    codes.office,
    if(length(codes.sic) = 4, substring(codes.sic, 1, 2), '') as major_group,
    major_groups.division,
    if(major_groups.division = '', 'Not classified', major_groups.division_title) as division_title,
    cast(codes.is_in_code_list as Bool) as is_in_code_list,
    {{ mart_provenance('sec_company_snapshot') }}
from codes
left join major_groups
    on toUInt16OrZero(substring(codes.sic, 1, 2)) = major_groups.major_group_number
