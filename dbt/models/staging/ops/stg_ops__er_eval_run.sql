{#-
    The evaluations of entity resolution on the gold set as ClickHouse reads them: the view
    ops.v_er_eval_run of the operational database, one row for each evaluation, variant and
    half (week 4 plan 3.3).
    The model holds no rows of its own: each query reads the operational database at that
    moment. Every column of a view in PostgreSQL arrives as Nullable; a column which the table
    declares NOT NULL loses the Nullable here, and a time carries the time zone UTC.
-#}
select
    assumeNotNull(eval_run_id) as eval_run_id,
    assumeNotNull(evaluation_id) as evaluation_id,
    assumeNotNull(match_version) as match_version,
    assumeNotNull(variant) as variant,
    assumeNotNull(half) as half,
    assumeNotNull(gold_strings) as gold_strings,
    assumeNotNull(in_universe) as in_universe,
    assumeNotNull(accepted) as accepted,
    assumeNotNull(correct) as correct,
    assumeNotNull(needs_review) as needs_review,
    precision_observed,
    precision_low,
    precision_high,
    recall,
    review_queue_rate,
    verdict,
    detail,
    assumeNotNull(gold_digest) as gold_digest,
    toTimeZone(assumeNotNull(evaluated_at), 'UTC') as evaluated_at,
    run_id,
    assumeNotNull(pipeline_version) as pipeline_version
from {{ ops_table('v_er_eval_run') }}
