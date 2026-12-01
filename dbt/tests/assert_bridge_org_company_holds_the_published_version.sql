{#-
    When the registry has a published match version, the bridge holds rows, and every row
    belongs to the published version (week 4 plan 3.3). An empty bridge beside a published
    version means that the build read another state of the decision table than the registry.
-#}
{{ config(tags=['news']) }}

with published as (
    select versions.match_version
    from {{ ref('stg_ops__er_match_version') }} as versions
    where versions.state = 'published'
),

bridge as (
    select
        count() as row_count,
        countIf(match_version not in (select published.match_version from published)) as other_version
    from {{ ref('bridge_org_company') }}
)

select
    bridge.row_count,
    bridge.other_version
from bridge
where
    (select count() from published) > 0
    and (bridge.row_count = 0 or bridge.other_version > 0)
