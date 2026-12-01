-- The watermarks of the mart partitions and the log of the mart builds (blueprint 7.3 and 7.7;
-- week 4 plan 3.3, WP-02 and WP-09; ADR-006).
--
--   ops.mart_build      one row for each planned build of a partition of a model. The plan task
--                       of marts_build writes the row with the inputs of the build; the record
--                       task writes the result once. A build which fails keeps the status
--                       'planned': the next run plans the partition again, and a partition which
--                       was planned by three runs without a result is set aside.
--   ops.mart_watermark  one row for each partition of a model: the copy of the newest recorded
--                       build. A partition whose silver data is newer than the row is stale and
--                       is built again.
--
-- Clocks: planned_at and built_at are the clock of the database.

CREATE TABLE ops.mart_build (
    mart_build_id                bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    model                        text        NOT NULL,
    -- The value of the partition expression as text: '2026-11-25' for a day, '202611' for a
    -- month. The value is not the internal partition identifier of ClickHouse.
    partition_id                 text        NOT NULL,
    run_mode                     text        NOT NULL,      -- 'hourly' | 'daily': the path of the run which planned the build
    reason                       text        NOT NULL,      -- why the plan took the partition, for example 'stale'
    -- The inputs of the build, fixed by the plan. Two builds are comparable when the four
    -- values and the document other_inputs are equal.
    silver_tables                text        NOT NULL DEFAULT '',  -- names in alphabetical order, joined by a comma
    silver_partition_version_id  bigint,                    -- the highest partition version of the silver tables for the partition
    match_version                text        REFERENCES ops.er_match_version,
    bridge_revision              bigint,
    -- Inputs which are no silver data, by name. For an aggregate: the newest build of each
    -- fact which the partition reads.
    other_inputs                 jsonb       NOT NULL DEFAULT '{}'::jsonb,
    silver_snapshot_ids          jsonb       NOT NULL DEFAULT '{}'::jsonb,  -- the pinned Iceberg snapshot of each silver table
    planned_at                   timestamptz NOT NULL DEFAULT clock_timestamp(),
    run_id                       text,                      -- the DAG run
    pipeline_version             text        NOT NULL,
    -- The result, written once.
    status                       text        NOT NULL DEFAULT 'planned',  -- 'planned' | 'built'
    row_count                    bigint,
    content_digest               text,
    built_at                     timestamptz,
    CONSTRAINT mart_build_names CHECK (model <> '' AND partition_id <> '' AND reason <> ''),
    CONSTRAINT mart_build_mode CHECK (run_mode IN ('hourly', 'daily')),
    CONSTRAINT mart_build_documents CHECK (jsonb_typeof(other_inputs) = 'object'
        AND jsonb_typeof(silver_snapshot_ids) = 'object'),
    CONSTRAINT mart_build_result CHECK (
        (status = 'planned' AND row_count IS NULL AND content_digest IS NULL AND built_at IS NULL)
        OR (status = 'built' AND row_count IS NOT NULL AND row_count >= 0
            AND content_digest IS NOT NULL AND built_at IS NOT NULL))
);

CREATE INDEX mart_build_by_partition ON ops.mart_build (model, partition_id, mart_build_id DESC);
CREATE INDEX mart_build_by_run ON ops.mart_build (run_id);

-- The log is evidence (exit gate of phase P3, rows 4 and 10): no row is deleted, the inputs of
-- a build never change, and the result is written once.
CREATE FUNCTION ops.guard_mart_build() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.status = 'built' THEN
        RAISE EXCEPTION 'ops.mart_build %: the result is recorded and cannot change',
            OLD.mart_build_id;
    END IF;
    IF (NEW.mart_build_id, NEW.model, NEW.partition_id, NEW.run_mode, NEW.reason,
        NEW.silver_tables, NEW.silver_partition_version_id, NEW.match_version,
        NEW.bridge_revision, NEW.other_inputs, NEW.silver_snapshot_ids, NEW.planned_at,
        NEW.run_id, NEW.pipeline_version)
       IS DISTINCT FROM
       (OLD.mart_build_id, OLD.model, OLD.partition_id, OLD.run_mode, OLD.reason,
        OLD.silver_tables, OLD.silver_partition_version_id, OLD.match_version,
        OLD.bridge_revision, OLD.other_inputs, OLD.silver_snapshot_ids, OLD.planned_at,
        OLD.run_id, OLD.pipeline_version) THEN
        RAISE EXCEPTION 'ops.mart_build %: only the result can be set', OLD.mart_build_id;
    END IF;
    -- One statement writes the whole result: a second statement finds the status built.
    IF NEW.status <> 'built' THEN
        RAISE EXCEPTION 'ops.mart_build %: the result is written whole, with the status built',
            OLD.mart_build_id;
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER mart_build_guard BEFORE UPDATE ON ops.mart_build
    FOR EACH ROW EXECUTE FUNCTION ops.guard_mart_build();

CREATE TRIGGER mart_build_keeps_rows BEFORE DELETE OR TRUNCATE ON ops.mart_build
    FOR EACH STATEMENT EXECUTE FUNCTION ops.refuse_change();

-- The table is state, and the log above is the evidence: a row can be removed when the
-- partition leaves the mart.
CREATE TABLE ops.mart_watermark (
    model                        text        NOT NULL,
    partition_id                 text        NOT NULL,
    silver_tables                text        NOT NULL DEFAULT '',
    silver_partition_version_id  bigint,
    match_version                text        REFERENCES ops.er_match_version,
    bridge_revision              bigint,
    other_inputs                 jsonb       NOT NULL DEFAULT '{}'::jsonb,
    silver_snapshot_ids          jsonb       NOT NULL DEFAULT '{}'::jsonb,
    row_count                    bigint      NOT NULL,
    content_digest               text        NOT NULL,
    built_at                     timestamptz NOT NULL,
    mart_build_id                bigint      NOT NULL REFERENCES ops.mart_build,
    run_id                       text,
    pipeline_version             text        NOT NULL,
    PRIMARY KEY (model, partition_id)
);

-- A watermark is the copy of the newest recorded build of the partition: no value of the row
-- differs from the log, and the watermark of a partition never moves back to an older build.
CREATE FUNCTION ops.guard_mart_watermark() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM ops.mart_build AS b
        WHERE b.mart_build_id = NEW.mart_build_id AND b.status = 'built'
          AND (b.model, b.partition_id, b.silver_tables, b.silver_partition_version_id,
               b.match_version, b.bridge_revision, b.other_inputs, b.silver_snapshot_ids,
               b.row_count, b.content_digest, b.built_at, b.run_id, b.pipeline_version)
              IS NOT DISTINCT FROM
              (NEW.model, NEW.partition_id, NEW.silver_tables, NEW.silver_partition_version_id,
               NEW.match_version, NEW.bridge_revision, NEW.other_inputs, NEW.silver_snapshot_ids,
               NEW.row_count, NEW.content_digest, NEW.built_at, NEW.run_id, NEW.pipeline_version)
    ) THEN
        RAISE EXCEPTION 'ops.mart_watermark % %: the row is not the copy of the recorded build %',
            NEW.model, NEW.partition_id, NEW.mart_build_id;
    END IF;
    IF EXISTS (
        SELECT 1 FROM ops.mart_build AS b
        WHERE b.model = NEW.model AND b.partition_id = NEW.partition_id
          AND b.status = 'built' AND b.mart_build_id > NEW.mart_build_id
    ) THEN
        RAISE EXCEPTION 'ops.mart_watermark % %: a newer build than % is recorded',
            NEW.model, NEW.partition_id, NEW.mart_build_id;
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER mart_watermark_guard BEFORE INSERT OR UPDATE ON ops.mart_watermark
    FOR EACH ROW EXECUTE FUNCTION ops.guard_mart_watermark();
