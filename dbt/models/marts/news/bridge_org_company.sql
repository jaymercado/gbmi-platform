{#-
    The bridge from an organisation string of the news to a company (blueprint 7.6): one row
    for each accepted string of one match version (week 4 plan 3.3, difference D67). The
    decisions auto_accept and accepted_override are acceptances; every other string stays in
    the decision table er_org_match.

    The match version is the published version of the registry. A run of the mart build reads
    the registry while the run pins the lake tables, and passes the version in the variable
    match_version: the bridge and the pinned decisions then belong to one version. A build
    without the variable reads the registry itself. Without a published version the bridge
    has no row.
-#}
{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by='org_string_id'
) }}

{%- set match_version = var('match_version', none) | string | trim %}

select
    org_string_id,
    org_string_norm,
    assumeNotNull(cik) as cik,
    decision,
    method,
    score,
    alias_norm,
    alias_type,
    alias_kind,
    match_version,
    bridge_revision,
    {{ mart_provenance('er_org_match') }}
from {{ ref('stg_er__org_match') }}
where
    decision in ('auto_accept', 'accepted_override')
    {% if match_version not in ('', 'None') -%}
        and match_version = {{ partition_literal(match_version) }}
    {%- else -%}
        and match_version in (
            select versions.match_version
            from {{ ref('stg_ops__er_match_version') }} as versions
            where versions.state = 'published'
        )
    {%- endif %}
