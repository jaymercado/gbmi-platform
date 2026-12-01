-- The registry of entity resolution (blueprint 7.3 and 8.8; week 4 plan 3.3 and WP-02).
--
--   ops.er_alias_snapshot  one row for each alias snapshot of the lake table ref_company_alias.
--                          At most one snapshot is promoted: matching reads the promoted
--                          snapshot only, so a daily change of the SEC data changes no decision.
--   ops.er_match_version   one row for each match version: the inputs of the decisions and a
--                          state. At most one version is published: the bridge reads that one.
--   ops.er_publication     one row for each run which made decisions readable. Append-only.
--   ops.er_eval_run        one row for each evaluation of a version on one half of the gold
--                          set, in one variant. Append-only.
--
-- The check constraints, the two partial unique indexes and the triggers are the last line of
-- defence: a bug in the code cannot publish two versions and cannot rewrite a publication.

CREATE TABLE ops.er_alias_snapshot (
    alias_snapshot_id   text        PRIMARY KEY,           -- 'a', the date of the SEC snapshot as 8 digits, 6 hexadecimal characters of a hash over the rows
    sec_snapshot_date   date        NOT NULL,              -- the partition of sec_company_snapshot which the build read
    state               text        NOT NULL DEFAULT 'built',  -- 'built' | 'promoted' | 'retired'
    alias_rows          bigint      NOT NULL,
    company_count       bigint      NOT NULL,              -- companies with one alias or more
    ambiguous_rows      bigint      NOT NULL,
    curated_left_out    integer     NOT NULL DEFAULT 0,    -- curated rows whose CIK the SEC snapshot does not hold
    counts              jsonb       NOT NULL DEFAULT '{}'::jsonb,  -- rows by alias type; ambiguous rows by reason
    content_digest      text        NOT NULL,
    lake_snapshot_id    bigint,                            -- the Iceberg snapshot of ref_company_alias after the commit
    built_at            timestamptz NOT NULL DEFAULT clock_timestamp(),
    promoted_at         timestamptz,                       -- the newest promotion
    retired_at          timestamptz,
    run_id              text,
    pipeline_version    text        NOT NULL,
    -- 15 characters: PyIceberg keeps at most 16 characters of a text value in the statistics of
    -- a data file, and a longer value would make every commit of a unit read the file.
    CONSTRAINT er_alias_snapshot_id CHECK (alias_snapshot_id ~ '^a[0-9]{8}[0-9a-f]{6}$'),
    CONSTRAINT er_alias_snapshot_state CHECK (
        (state = 'built' AND promoted_at IS NULL AND retired_at IS NULL)
        OR (state = 'promoted' AND promoted_at IS NOT NULL AND retired_at IS NULL)
        OR (state = 'retired' AND promoted_at IS NOT NULL AND retired_at IS NOT NULL)),
    CONSTRAINT er_alias_snapshot_counts CHECK (alias_rows >= 0 AND company_count >= 0
        AND ambiguous_rows >= 0 AND ambiguous_rows <= alias_rows AND curated_left_out >= 0)
);

CREATE UNIQUE INDEX er_alias_snapshot_one_promoted
    ON ops.er_alias_snapshot ((true)) WHERE state = 'promoted';

CREATE TABLE ops.er_match_version (
    match_version               text             PRIMARY KEY,   -- 'm' and 12 hexadecimal characters of the hash of the inputs
    alias_snapshot_id           text             NOT NULL REFERENCES ops.er_alias_snapshot,
    state                       text             NOT NULL DEFAULT 'building',  -- 'building' | 'published' | 'retired'
    -- The hashed inputs: the alias snapshot, a digest of each seed, the threshold and the three
    -- version constants. The Git commit is no input (week 4 plan, D58).
    inputs                      jsonb            NOT NULL,
    review_threshold            double precision NOT NULL,
    text_normalisation_version  integer          NOT NULL,
    er_normalisation_version    integer          NOT NULL,
    er_logic_version            integer          NOT NULL,
    created_at                  timestamptz      NOT NULL DEFAULT clock_timestamp(),
    published_at                timestamptz,               -- the newest publication of the version
    retired_at                  timestamptz,
    run_id                      text,
    pipeline_version            text             NOT NULL,
    CONSTRAINT er_match_version_id CHECK (match_version ~ '^m[0-9a-f]{12}$'),
    -- A version which was never published stays 'building'. A retired version can be published
    -- again when the inputs return to an older state.
    CONSTRAINT er_match_version_state CHECK (
        (state = 'building' AND published_at IS NULL AND retired_at IS NULL)
        OR (state = 'published' AND published_at IS NOT NULL AND retired_at IS NULL)
        OR (state = 'retired' AND published_at IS NOT NULL AND retired_at IS NOT NULL)),
    CONSTRAINT er_match_version_threshold CHECK (review_threshold BETWEEN 0 AND 100),
    CONSTRAINT er_match_version_constants CHECK (text_normalisation_version >= 1
        AND er_normalisation_version >= 1 AND er_logic_version >= 1)
);

CREATE UNIQUE INDEX er_match_version_one_published
    ON ops.er_match_version ((true)) WHERE state = 'published';

CREATE TABLE ops.er_publication (
    publication_id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    match_version            text        NOT NULL REFERENCES ops.er_match_version,
    -- A whole number which grows with each publication which changes the readable decisions:
    -- a run which adds a decision, and a run which publishes another version.
    bridge_revision          bigint      NOT NULL,
    run_kind                 text        NOT NULL,          -- 'full' | 'incremental'
    decided_unit             text,                          -- the unit of er_org_match which the run replaced: 'full' or a UTC date; NULL when the run added no decision
    lake_snapshot_id         bigint,                        -- the Iceberg snapshot of er_org_match after the run
    -- The newest partition version of gdelt_gkg_org which the run has read: the next
    -- incremental run starts above the value.
    read_through_version_id  bigint      NOT NULL,
    units_read               integer     NOT NULL,
    strings_added            bigint      NOT NULL,          -- decisions which the run added
    -- The decisions of the version after the run, by kind.
    auto_accept              bigint      NOT NULL,
    accepted_override        bigint      NOT NULL,
    rejected_negative        bigint      NOT NULL,
    rejected_override        bigint      NOT NULL,
    needs_review             bigint      NOT NULL,
    unmatched                bigint      NOT NULL,
    published_at             timestamptz NOT NULL DEFAULT clock_timestamp(),
    run_id                   text,
    pipeline_version         text        NOT NULL,
    CONSTRAINT er_publication_kind CHECK (run_kind IN ('full', 'incremental')),
    CONSTRAINT er_publication_counts CHECK (bridge_revision >= 0 AND read_through_version_id >= 0
        AND units_read >= 0 AND strings_added >= 0 AND auto_accept >= 0
        AND accepted_override >= 0 AND rejected_negative >= 0 AND rejected_override >= 0
        AND needs_review >= 0 AND unmatched >= 0)
);

CREATE INDEX er_publication_by_version ON ops.er_publication (match_version, publication_id DESC);

CREATE TRIGGER er_publication_append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON ops.er_publication
    FOR EACH STATEMENT EXECUTE FUNCTION ops.refuse_change();

CREATE TABLE ops.er_eval_run (
    eval_run_id         bigint           GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    match_version       text             NOT NULL REFERENCES ops.er_match_version,
    variant             text             NOT NULL,          -- 'automatic' | 'without_lists' | 'effective'
    half                text             NOT NULL,          -- 'tuning' | 'held_out'
    gold_strings        integer          NOT NULL,          -- labelled strings of the half
    in_universe         integer          NOT NULL,          -- strings with the label company_in_universe
    accepted            integer          NOT NULL,          -- strings which the cascade accepts in the variant
    correct             integer          NOT NULL,          -- accepted strings with the label company_in_universe and the CIK of the label
    needs_review        integer          NOT NULL,
    precision_observed  double precision,                   -- correct / accepted; NULL when nothing is accepted
    precision_low       double precision,                   -- the 95% Wilson interval
    precision_high      double precision,
    recall              double precision,                   -- correct / in_universe; NULL without such a string
    review_queue_rate   double precision,                   -- needs_review / gold_strings
    -- The gate of blueprint 3.4 on the held-out half, or the rule which refuses a publication
    -- on the tuning half; NULL for a row which carries neither.
    verdict             text,
    detail              jsonb            NOT NULL DEFAULT '{}'::jsonb,  -- counts by stratum and by alias type
    gold_digest         text             NOT NULL,          -- the content of the gold seed which the run read
    evaluated_at        timestamptz      NOT NULL DEFAULT clock_timestamp(),
    run_id              text,
    pipeline_version    text             NOT NULL,
    CONSTRAINT er_eval_run_variant CHECK (variant IN ('automatic', 'without_lists', 'effective')),
    CONSTRAINT er_eval_run_half CHECK (half IN ('tuning', 'held_out')),
    CONSTRAINT er_eval_run_counts CHECK (gold_strings >= 0
        AND in_universe BETWEEN 0 AND gold_strings
        AND accepted BETWEEN 0 AND gold_strings
        AND needs_review BETWEEN 0 AND gold_strings
        AND correct BETWEEN 0 AND accepted
        AND correct <= in_universe),
    CONSTRAINT er_eval_run_ratios CHECK (
        (precision_observed IS NULL OR precision_observed BETWEEN 0 AND 1)
        AND (precision_low IS NULL OR precision_low BETWEEN 0 AND 1)
        AND (precision_high IS NULL OR precision_high BETWEEN 0 AND 1)
        AND (recall IS NULL OR recall BETWEEN 0 AND 1)
        AND (review_queue_rate IS NULL OR review_queue_rate BETWEEN 0 AND 1)),
    -- A precision exists exactly when a string is accepted, with the whole interval.
    CONSTRAINT er_eval_run_precision CHECK (
        (accepted = 0 AND num_nonnulls(precision_observed, precision_low, precision_high) = 0)
        OR (accepted > 0 AND num_nulls(precision_observed, precision_low, precision_high) = 0
            AND precision_low <= precision_observed AND precision_observed <= precision_high)),
    CONSTRAINT er_eval_run_verdict CHECK (verdict IS NULL OR verdict IN (
        'gate_passed', 'gate_failed', 'gate_advisory', 'publication_allowed', 'publication_refused'))
);

CREATE INDEX er_eval_run_by_version ON ops.er_eval_run (match_version, eval_run_id DESC);

CREATE TRIGGER er_eval_run_append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON ops.er_eval_run
    FOR EACH STATEMENT EXECUTE FUNCTION ops.refuse_change();
