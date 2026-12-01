{#-
    The numbers of entity resolution for each publication (blueprint 7.6; week 4 plan 3.3):
    the decisions of the match version after the run, by kind, and the evaluation on the gold
    set which was the newest of the version when the run published.

    The evaluation is the variant "automatic": the cascade without the overrides, the number
    of the gate. An evaluation has one row for each half of the gold set; the model puts the
    two halves side by side. A publication before the first evaluation of its version has no
    evaluation. Rebuilt in full on every build.
-#}
{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by='publication_id'
) }}

with evaluations as (
    select
        evaluation_id,
        match_version,
        max(evaluated_at) as evaluated_at,
        toUInt32(sumIf(gold_strings, half = 'held_out')) as held_out_gold_strings,
        toUInt32(sumIf(accepted, half = 'held_out')) as held_out_accepted,
        toUInt32(sumIf(correct, half = 'held_out')) as held_out_correct,
        anyIf(precision_observed, half = 'held_out') as held_out_precision,
        anyIf(precision_low, half = 'held_out') as held_out_precision_low,
        anyIf(precision_high, half = 'held_out') as held_out_precision_high,
        anyIf(recall, half = 'held_out') as held_out_recall,
        anyIf(verdict, half = 'held_out') as held_out_verdict,
        toUInt32(sumIf(accepted, half = 'tuning')) as tuning_accepted,
        toUInt32(sumIf(correct, half = 'tuning')) as tuning_correct,
        anyIf(precision_observed, half = 'tuning') as tuning_precision,
        anyIf(verdict, half = 'tuning') as tuning_verdict
    from {{ ref('stg_ops__er_eval_run') }}
    where variant = 'automatic'
    group by
        evaluation_id,
        match_version
)

select
    publications.publication_id,
    publications.match_version,
    publications.bridge_revision,
    publications.run_kind,
    publications.decided_unit,
    publications.units_read,
    publications.strings_added,
    publications.auto_accept,
    publications.accepted_override,
    publications.rejected_negative,
    publications.rejected_override,
    publications.needs_review,
    publications.unmatched,
    publications.auto_accept + publications.accepted_override + publications.rejected_negative
    + publications.rejected_override + publications.needs_review + publications.unmatched as decisions,
    publications.published_at,
    cast(
        publications.publication_id = (
            select max(newest.publication_id)
            from {{ ref('stg_ops__er_publication') }} as newest
        ) as Bool
    ) as is_latest,
    evaluations.evaluation_id,
    if(evaluations.evaluation_id = '', null, evaluations.evaluated_at) as evaluated_at,
    evaluations.held_out_gold_strings,
    evaluations.held_out_accepted,
    evaluations.held_out_correct,
    evaluations.held_out_precision,
    evaluations.held_out_precision_low,
    evaluations.held_out_precision_high,
    evaluations.held_out_recall,
    evaluations.held_out_verdict,
    evaluations.tuning_accepted,
    evaluations.tuning_correct,
    evaluations.tuning_precision,
    evaluations.tuning_verdict,
    now64(3, 'UTC') as _built_at,
    '{{ invocation_id }}' as _dbt_invocation_id
from {{ ref('stg_ops__er_publication') }} as publications
asof left join evaluations
    on
        publications.match_version = evaluations.match_version
        and publications.published_at >= evaluations.evaluated_at
