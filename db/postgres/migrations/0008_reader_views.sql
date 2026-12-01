-- Reader views for ClickHouse (week 4 plan 3.3 and WP-02).
--
-- ClickHouse reads the operational data through the named collection pg_ops, as the role
-- gbmi_ro. Each view gives plain column types: a jsonb column arrives as text, and no column
-- is an array. The role reads a view through the default privileges of the schema (the service
-- postgres-roles), so no statement here names the role.

CREATE VIEW ops.v_pipeline_run AS
SELECT pipeline_run_id, entry_point, dag_id, task_id, run_id, try_number, as_of, started_at,
       ended_at, duration_ms, status, row_count, byte_count, pipeline_version, error,
       detail::text AS detail
FROM ops.pipeline_run;

CREATE VIEW ops.v_dq_result AS
SELECT dq_result_id, gate, check_name, status, observed_value, threshold, source, feed,
       table_name, unit, run_id, detail::text AS detail, created_at
FROM ops.dq_result;

CREATE VIEW ops.v_er_alias_snapshot AS
SELECT alias_snapshot_id, sec_snapshot_date, state, alias_rows, company_count, ambiguous_rows,
       curated_left_out, counts::text AS counts, content_digest, lake_snapshot_id, built_at,
       promoted_at, retired_at, run_id, pipeline_version
FROM ops.er_alias_snapshot;

CREATE VIEW ops.v_er_match_version AS
SELECT match_version, alias_snapshot_id, state, review_threshold, text_normalisation_version,
       er_normalisation_version, er_logic_version, created_at, published_at, retired_at, run_id,
       pipeline_version, inputs::text AS inputs
FROM ops.er_match_version;

CREATE VIEW ops.v_er_publication AS
SELECT publication_id, match_version, bridge_revision, run_kind, decided_unit, lake_snapshot_id,
       read_through_version_id, units_read, strings_added, auto_accept, accepted_override,
       rejected_negative, rejected_override, needs_review, unmatched, detail::text AS detail,
       published_at, run_id, pipeline_version
FROM ops.er_publication;

CREATE VIEW ops.v_er_eval_run AS
SELECT eval_run_id, evaluation_id, match_version, variant, half, gold_strings, in_universe,
       accepted, correct, needs_review, precision_observed, precision_low, precision_high,
       recall, review_queue_rate, verdict, detail::text AS detail, gold_digest, evaluated_at,
       run_id, pipeline_version
FROM ops.er_eval_run;

CREATE VIEW ops.v_mart_build AS
SELECT mart_build_id, model, partition_id, run_mode, reason, silver_tables,
       silver_partition_version_id, match_version, bridge_revision,
       other_inputs::text AS other_inputs, silver_snapshot_ids::text AS silver_snapshot_ids,
       planned_at, run_id, pipeline_version, status, row_count, content_digest, built_at
FROM ops.mart_build;

CREATE VIEW ops.v_mart_watermark AS
SELECT model, partition_id, silver_tables, silver_partition_version_id, match_version,
       bridge_revision, other_inputs::text AS other_inputs,
       silver_snapshot_ids::text AS silver_snapshot_ids, row_count, content_digest, built_at,
       mart_build_id, run_id, pipeline_version
FROM ops.mart_watermark;
