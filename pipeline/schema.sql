-- Horizon-owned pipeline data lives in its own schema. Run-scoped keys make
-- snapshots repeatable and keep concurrent Dagster runs from overwriting one
-- another. Consumers should use only runs with status = 'complete'.

CREATE SCHEMA IF NOT EXISTS horizon_gt_features;
-- A pool marker is committed only after the source snapshot and every
-- repository capture have passed their completeness checks.
CREATE TABLE IF NOT EXISTS horizon_gt_features.pool_runs (
    pool_run_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    season_type TEXT NOT NULL CHECK (season_type IN ('FALL', 'SPRING')),
    season_year INT NOT NULL,
    source_dagster_run_id TEXT NOT NULL,
    repository_run_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    status TEXT NOT NULL CHECK (status IN ('running', 'complete', 'failed')),
    request_stats JSONB NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS pool_runs_season_completed_idx
    ON horizon_gt_features.pool_runs (season_type, season_year, completed_at DESC)
    WHERE status='complete';
CREATE TABLE IF NOT EXISTS horizon_gt_features.pool_consumptions (
    pool_run_id UUID PRIMARY KEY REFERENCES horizon_gt_features.pool_runs(pool_run_id),
    signals_dagster_run_id TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    status TEXT NOT NULL CHECK (status IN ('running', 'complete', 'failed'))
);

-- Successful optional-source exports, including legitimately empty batches.
-- Callers write this evidence in the same transaction as their source rows.
CREATE TABLE IF NOT EXISTS horizon_gt_features.source_fetch_runs (
    dagster_run_id TEXT NOT NULL,
    source_key TEXT NOT NULL CHECK (source_key IN ('survey', 'sows')),
    season_type TEXT NOT NULL CHECK (season_type IN ('FALL', 'SPRING')),
    season_year INTEGER NOT NULL CHECK (season_year > 0),
    retrieved_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    status TEXT NOT NULL CHECK (status = 'complete'),
    row_counts JSONB NOT NULL CHECK (jsonb_typeof(row_counts) = 'object'),
    source_version TEXT,
    PRIMARY KEY (dagster_run_id, source_key)
);
CREATE INDEX IF NOT EXISTS source_fetch_runs_latest_idx
    ON horizon_gt_features.source_fetch_runs
    (source_key, season_type, season_year, completed_at DESC);

-- T3.4 private survey export. Fetch markers reconcile empty/removal state without deleting history.
CREATE TABLE IF NOT EXISTS horizon_gt_features.survey_rounds (
    round_id TEXT PRIMARY KEY,
    season_type TEXT NOT NULL CHECK (season_type IN ('FALL', 'SPRING')),
    season_year INTEGER NOT NULL CHECK (season_year BETWEEN 2000 AND 2200),
    month TEXT NOT NULL,
    opens_at TIMESTAMPTZ NOT NULL,
    closes_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('scheduled', 'open', 'closed')),
    retrieved_at TIMESTAMPTZ NOT NULL,
    last_seen_fetch_run_id TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS survey_rounds_season_idx
    ON horizon_gt_features.survey_rounds (season_type, season_year, last_seen_fetch_run_id);

CREATE TABLE IF NOT EXISTS horizon_gt_features.survey_answers (
    response_id TEXT NOT NULL,
    question_key TEXT NOT NULL,
    round_id TEXT NOT NULL REFERENCES horizon_gt_features.survey_rounds(round_id),
    project_pk TEXT NOT NULL,
    respondent_pk TEXT NOT NULL,
    respondent_role TEXT NOT NULL,
    ratee_pk TEXT NOT NULL,
    ratee_role TEXT NOT NULL,
    value SMALLINT CHECK (value IN (1, 2, 3)),
    submitted_at TIMESTAMPTZ NOT NULL,
    retrieved_at TIMESTAMPTZ NOT NULL,
    last_seen_fetch_run_id TEXT NOT NULL,
    PRIMARY KEY (response_id, question_key)
);
CREATE INDEX IF NOT EXISTS survey_answers_ratee_question_idx
    ON horizon_gt_features.survey_answers (project_pk, ratee_pk, question_key, round_id);
CREATE INDEX IF NOT EXISTS survey_answers_fetch_idx
    ON horizon_gt_features.survey_answers (last_seen_fetch_run_id);

-- T1.1 season-wide source ingestion has no repository pipeline_runs row. Keep
-- its Dagster run and completeness counts in a separate additive manifest.
CREATE TABLE IF NOT EXISTS horizon_gt_features.project_source_runs (
    dagster_run_id TEXT PRIMARY KEY,
    season_type TEXT NOT NULL,
    season_year INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status = 'complete'),
    started_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ NOT NULL,
    persisted_counts JSONB NOT NULL,
    CONSTRAINT project_source_runs_status_completion_check
        CHECK (completed_at IS NOT NULL)
);

CREATE TABLE IF NOT EXISTS horizon_gt_features.pipeline_runs (
    run_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    organization TEXT NOT NULL,
    repository TEXT NOT NULL,
    default_branch TEXT NOT NULL,
    source_commit_sha TEXT NOT NULL,
    source_retrieved_at TIMESTAMPTZ NOT NULL,
    files_tracked INTEGER NOT NULL CHECK (files_tracked >= 0),
    files_captured INTEGER NOT NULL CHECK (files_captured >= 0),
    files_skipped_binary INTEGER NOT NULL CHECK (files_skipped_binary >= 0),
    files_empty INTEGER NOT NULL CHECK (files_empty >= 0),
    files_failed INTEGER NOT NULL CHECK (files_failed >= 0),
    roster_source TEXT NOT NULL,
    roster_retrieved_at TIMESTAMPTZ NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ,
    persisted_counts JSONB NOT NULL DEFAULT '{}'::jsonb,
    CONSTRAINT pipeline_runs_files_accounted_check
        CHECK (files_tracked = files_captured + files_skipped_binary + files_empty + files_failed),
    CONSTRAINT pipeline_runs_status_allowed_check
        CHECK (status IN ('incomplete', 'complete')),
    CONSTRAINT pipeline_runs_completion_check
        CHECK ((status = 'incomplete' AND completed_at IS NULL) OR
               (status = 'complete' AND completed_at IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS pipeline_runs_repository_idx
    ON horizon_gt_features.pipeline_runs (organization, repository, started_at DESC);
CREATE INDEX IF NOT EXISTS pipeline_runs_complete_idx
    ON horizon_gt_features.pipeline_runs (completed_at DESC, organization, repository)
    WHERE status = 'complete';

-- One row per surviving source line. Full porcelain fields are retained for
-- re-analysis; run_id joins to pipeline_runs for the source commit and fetch time.
CREATE TABLE IF NOT EXISTS horizon_gt_features.blame_records (
    run_id TEXT NOT NULL REFERENCES horizon_gt_features.pipeline_runs(run_id),
    organization TEXT NOT NULL,
    repository TEXT NOT NULL,
    blamed_file_path TEXT NOT NULL,
    line_number_in_file INTEGER NOT NULL CHECK (line_number_in_file > 0),
    commit_sha TEXT NOT NULL,
    commit_summary TEXT NOT NULL,
    consecutive_line_count INTEGER CHECK (consecutive_line_count > 0),
    line_number_at_origin INTEGER NOT NULL CHECK (line_number_at_origin > 0),
    author_name TEXT NOT NULL,
    author_email TEXT NOT NULL,
    authored_at_epoch BIGINT NOT NULL,
    author_utc_offset TEXT NOT NULL,
    committer_name TEXT NOT NULL,
    committer_email TEXT NOT NULL,
    committed_at_epoch BIGINT NOT NULL,
    committer_utc_offset TEXT NOT NULL,
    origin_file_path TEXT NOT NULL,
    previous_commit_sha TEXT,
    previous_file_path TEXT,
    reaches_history_boundary BOOLEAN NOT NULL,
    authentik_user_pk TEXT,
    identity_resolution TEXT NOT NULL CHECK (
        identity_resolution IN ('directory_email', 'ambiguous_email', 'unmatched')
    ),
    PRIMARY KEY (run_id, organization, repository, blamed_file_path, line_number_in_file)
);

CREATE INDEX IF NOT EXISTS blame_records_member_idx
    ON horizon_gt_features.blame_records (run_id, authentik_user_pk)
    WHERE authentik_user_pk IS NOT NULL;
CREATE INDEX IF NOT EXISTS blame_records_commit_idx
    ON horizon_gt_features.blame_records (run_id, organization, repository, commit_sha);

-- T2.5: compact downstream read model; retained for every complete run.
CREATE TABLE IF NOT EXISTS horizon_gt_features.blame_commit_summary (
    run_id TEXT NOT NULL REFERENCES horizon_gt_features.pipeline_runs(run_id),
    organization TEXT NOT NULL,
    repository TEXT NOT NULL,
    blamed_file_path TEXT NOT NULL,
    commit_sha TEXT NOT NULL,
    author_name TEXT NOT NULL,
    author_email TEXT NOT NULL,
    authentik_user_pk TEXT,
    identity_resolution TEXT NOT NULL CHECK (
        identity_resolution IN ('directory_email', 'ambiguous_email', 'unmatched')
    ),
    authored_at TIMESTAMPTZ NOT NULL,
    eligible BOOLEAN NOT NULL,
    eligibility_reason TEXT NOT NULL,
    reaches_history_boundary BOOLEAN NOT NULL,
    line_count INTEGER NOT NULL CHECK (line_count > 0),
    PRIMARY KEY (run_id, organization, repository, blamed_file_path, commit_sha)
);
CREATE INDEX IF NOT EXISTS blame_commit_summary_member_idx
    ON horizon_gt_features.blame_commit_summary (run_id, authentik_user_pk) WHERE eligible;
CREATE INDEX IF NOT EXISTS blame_commit_summary_repo_idx
    ON horizon_gt_features.blame_commit_summary (organization, repository, run_id);

-- Each existing metric table is a run snapshot. Re-running a step replaces
-- only that run's rows, including replacing them with an empty result.
CREATE TABLE IF NOT EXISTS horizon_gt_features.file_ownership (
    run_id TEXT NOT NULL,
    organization TEXT NOT NULL,
    repository TEXT NOT NULL,
    file_path TEXT NOT NULL,
    author_name TEXT NOT NULL,
    author_email TEXT NOT NULL,
    surviving_lines INTEGER NOT NULL CHECK (surviving_lines > 0),
    file_lines INTEGER NOT NULL CHECK (file_lines > 0),
    ownership_share DOUBLE PRECISION NOT NULL CHECK (ownership_share >= 0 AND ownership_share <= 1),
    PRIMARY KEY (run_id, organization, repository, file_path, author_name, author_email)
);

CREATE TABLE IF NOT EXISTS horizon_gt_features.member_repository_ownership (
    run_id TEXT NOT NULL,
    organization TEXT NOT NULL,
    repository TEXT NOT NULL,
    author_name TEXT NOT NULL,
    author_email TEXT NOT NULL,
    surviving_lines INTEGER NOT NULL CHECK (surviving_lines > 0),
    repository_lines INTEGER NOT NULL CHECK (repository_lines > 0),
    ownership_share DOUBLE PRECISION NOT NULL CHECK (ownership_share >= 0 AND ownership_share <= 1),
    files_owned INTEGER NOT NULL CHECK (files_owned > 0),
    majority_owned_files INTEGER NOT NULL CHECK (majority_owned_files >= 0),
    rank INTEGER NOT NULL CHECK (rank > 0),
    PRIMARY KEY (run_id, organization, repository, author_name, author_email)
);

CREATE TABLE IF NOT EXISTS horizon_gt_features.member_ownership (
    run_id TEXT NOT NULL,
    organization TEXT NOT NULL,
    author_name TEXT NOT NULL,
    author_email TEXT NOT NULL,
    surviving_lines INTEGER NOT NULL CHECK (surviving_lines > 0),
    surviving_commits INTEGER NOT NULL CHECK (surviving_commits >= 0),
    files_owned INTEGER NOT NULL CHECK (files_owned > 0),
    repositories INTEGER NOT NULL CHECK (repositories > 0),
    majority_owned_files INTEGER NOT NULL CHECK (majority_owned_files >= 0),
    average_file_share DOUBLE PRECISION NOT NULL CHECK (average_file_share >= 0 AND average_file_share <= 1),
    PRIMARY KEY (run_id, organization, author_name, author_email)
);

CREATE INDEX IF NOT EXISTS file_ownership_repository_idx
    ON horizon_gt_features.file_ownership (run_id, organization, repository);
CREATE INDEX IF NOT EXISTS member_repository_ownership_repository_idx
    ON horizon_gt_features.member_repository_ownership (run_id, organization, repository);
CREATE INDEX IF NOT EXISTS member_ownership_identity_idx
    ON horizon_gt_features.member_ownership (run_id, organization, author_email);

CREATE TABLE IF NOT EXISTS horizon_gt_features.member_roster_snapshot (
    run_id TEXT NOT NULL,
    authentik_user_pk TEXT NOT NULL,
    username TEXT NOT NULL,
    email TEXT NOT NULL,
    display_name TEXT NOT NULL,
    is_active BOOLEAN NOT NULL,
    retrieved_at TIMESTAMPTZ NOT NULL,
    source_name TEXT NOT NULL,
    PRIMARY KEY (run_id, authentik_user_pk)
);
CREATE INDEX IF NOT EXISTS member_roster_snapshot_email_idx
    ON horizon_gt_features.member_roster_snapshot (run_id, email)
    INCLUDE (authentik_user_pk);
CREATE INDEX IF NOT EXISTS member_roster_snapshot_username_idx
    ON horizon_gt_features.member_roster_snapshot (run_id, username)
    INCLUDE (authentik_user_pk);

CREATE TABLE IF NOT EXISTS horizon_gt_features.git_identity_mapping (
    run_id TEXT NOT NULL,
    author_name TEXT NOT NULL,
    author_email TEXT NOT NULL,
    authentik_user_pk TEXT,
    match_method TEXT NOT NULL CHECK (
        match_method IN ('directory_email', 'ambiguous_email', 'unmatched')
    ),
    candidate_count INTEGER NOT NULL CHECK (candidate_count >= 0),
    evidence_sources TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    blame_line_count BIGINT NOT NULL DEFAULT 0
        CONSTRAINT git_identity_blame_count_check CHECK (blame_line_count >= 0),
    pull_request_commit_count BIGINT NOT NULL DEFAULT 0
        CONSTRAINT git_identity_pr_count_check CHECK (pull_request_commit_count >= 0),
    source_name TEXT NOT NULL,
    source_retrieved_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (run_id, author_name, author_email)
);
CREATE INDEX IF NOT EXISTS git_identity_mapping_member_idx
    ON horizon_gt_features.git_identity_mapping (run_id, authentik_user_pk);

CREATE TABLE IF NOT EXISTS horizon_gt_features.eligible_file_ownership (
    run_id TEXT NOT NULL,
    organization TEXT NOT NULL,
    repository TEXT NOT NULL,
    file_path TEXT NOT NULL,
    authentik_user_pk TEXT,
    identity_resolution TEXT NOT NULL CHECK (
        identity_resolution IN ('directory_email', 'ambiguous_email', 'unmatched')
    ),
    identity_key TEXT NOT NULL,
    raw_author_identities_json JSONB NOT NULL,
    eligible_source_lines INTEGER NOT NULL CHECK (eligible_source_lines > 0),
    eligible_file_lines INTEGER NOT NULL CHECK (eligible_file_lines > 0),
    non_boundary_source_lines INTEGER NOT NULL CHECK (
        non_boundary_source_lines >= 0 AND non_boundary_source_lines <= eligible_source_lines
    ),
    ownership_share DOUBLE PRECISION NOT NULL CHECK (ownership_share >= 0 AND ownership_share <= 1),
    non_boundary_ownership_share DOUBLE PRECISION NOT NULL CHECK (
        non_boundary_ownership_share >= 0 AND non_boundary_ownership_share <= 1
    ),
    PRIMARY KEY (run_id, organization, repository, file_path, identity_resolution, identity_key)
);
CREATE INDEX IF NOT EXISTS eligible_file_ownership_member_idx
    ON horizon_gt_features.eligible_file_ownership (run_id, authentik_user_pk);

CREATE TABLE IF NOT EXISTS horizon_gt_features.engineering_contribution (
    run_id TEXT NOT NULL,
    organization TEXT NOT NULL,
    repository TEXT NOT NULL,
    authentik_user_pk TEXT,
    identity_resolution TEXT NOT NULL CHECK (
        identity_resolution IN ('directory_email', 'ambiguous_email', 'unmatched')
    ),
    identity_key TEXT NOT NULL,
    raw_author_identities_json JSONB NOT NULL,
    eligible_source_lines INTEGER NOT NULL CHECK (eligible_source_lines > 0),
    non_boundary_surviving_lines INTEGER NOT NULL CHECK (non_boundary_surviving_lines >= 0),
    log_non_boundary_surviving_lines DOUBLE PRECISION NOT NULL CHECK (log_non_boundary_surviving_lines >= 0),
    eligible_repository_lines INTEGER NOT NULL CHECK (eligible_repository_lines > 0),
    non_boundary_repository_lines INTEGER NOT NULL CHECK (non_boundary_repository_lines >= 0),
    repository_ownership_share DOUBLE PRECISION NOT NULL CHECK (repository_ownership_share >= 0 AND repository_ownership_share <= 1),
    non_boundary_repository_share DOUBLE PRECISION NOT NULL CHECK (non_boundary_repository_share >= 0 AND non_boundary_repository_share <= 1),
    files_owned INTEGER NOT NULL CHECK (files_owned > 0),
    majority_owned_files INTEGER NOT NULL CHECK (majority_owned_files >= 0),
    surviving_commits INTEGER NOT NULL CHECK (surviving_commits >= 0),
    eligible_repository_files INTEGER NOT NULL CHECK (eligible_repository_files > 0),
    PRIMARY KEY (run_id, organization, repository, identity_resolution, identity_key)
);
CREATE INDEX IF NOT EXISTS engineering_contribution_member_idx
    ON horizon_gt_features.engineering_contribution (run_id, authentik_user_pk);

CREATE TABLE IF NOT EXISTS horizon_gt_features.member_pr_review_counts (
    member_id TEXT NOT NULL,
    dagster_run_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    reviews_written_count INTEGER NOT NULL CHECK (reviews_written_count >= 0),
    approvals_given_count INTEGER NOT NULL CHECK (approvals_given_count >= 0),
    changes_requested_count INTEGER NOT NULL CHECK (changes_requested_count >= 0),
    PRIMARY KEY (member_id, dagster_run_id)
);
CREATE INDEX IF NOT EXISTS member_pr_review_counts_run_idx
    ON horizon_gt_features.member_pr_review_counts (dagster_run_id, member_id);

CREATE TABLE IF NOT EXISTS horizon_gt_features.pr_linked_commit_messages (
    organization TEXT NOT NULL,
    repository TEXT NOT NULL,
    pull_request_number BIGINT NOT NULL CHECK (pull_request_number > 0),
    commit_sha TEXT NOT NULL,
    author_name TEXT NOT NULL,
    author_email TEXT NOT NULL,
    authentik_user_pk TEXT,
    identity_resolution TEXT NOT NULL
        CONSTRAINT pr_linked_commit_identity_resolution_check
        CHECK (identity_resolution IN ('directory_email', 'ambiguous_email', 'unmatched')),
    candidate_count INTEGER NOT NULL
        CONSTRAINT pr_linked_commit_candidate_count_check CHECK (candidate_count >= 0),
    committed_at TIMESTAMPTZ NOT NULL,
    message TEXT NOT NULL,
    dagster_run_id TEXT NOT NULL REFERENCES horizon_gt_features.pipeline_runs(run_id),
    CONSTRAINT pr_linked_commit_messages_run_pkey
        PRIMARY KEY (dagster_run_id, organization, repository, pull_request_number, commit_sha)
);
CREATE INDEX IF NOT EXISTS pr_linked_commit_messages_repository_idx
    ON horizon_gt_features.pr_linked_commit_messages
       (organization, repository, pull_request_number, committed_at DESC);

-- Upgrade databases created by earlier Horizon versions. CREATE TABLE IF NOT
-- EXISTS does not add columns, and the PR-message key used to overwrite runs.
ALTER TABLE horizon_gt_features.git_identity_mapping
    ADD COLUMN IF NOT EXISTS evidence_sources TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    ADD COLUMN IF NOT EXISTS blame_line_count BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS pull_request_commit_count BIGINT NOT NULL DEFAULT 0;

ALTER TABLE horizon_gt_features.pr_linked_commit_messages
    ADD COLUMN IF NOT EXISTS authentik_user_pk TEXT,
    ADD COLUMN IF NOT EXISTS identity_resolution TEXT NOT NULL DEFAULT 'unmatched',
    ADD COLUMN IF NOT EXISTS candidate_count INTEGER NOT NULL DEFAULT 0;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'horizon_gt_features.git_identity_mapping'::regclass
          AND conname = 'git_identity_blame_count_check'
    ) THEN
        ALTER TABLE horizon_gt_features.git_identity_mapping
            ADD CONSTRAINT git_identity_blame_count_check CHECK (blame_line_count >= 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'horizon_gt_features.git_identity_mapping'::regclass
          AND conname = 'git_identity_pr_count_check'
    ) THEN
        ALTER TABLE horizon_gt_features.git_identity_mapping
            ADD CONSTRAINT git_identity_pr_count_check
            CHECK (pull_request_commit_count >= 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'horizon_gt_features.pr_linked_commit_messages'::regclass
          AND conname = 'pr_linked_commit_identity_resolution_check'
    ) THEN
        ALTER TABLE horizon_gt_features.pr_linked_commit_messages
            ADD CONSTRAINT pr_linked_commit_identity_resolution_check
            CHECK (identity_resolution IN ('directory_email', 'ambiguous_email', 'unmatched'));
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'horizon_gt_features.pr_linked_commit_messages'::regclass
          AND conname = 'pr_linked_commit_candidate_count_check'
    ) THEN
        ALTER TABLE horizon_gt_features.pr_linked_commit_messages
            ADD CONSTRAINT pr_linked_commit_candidate_count_check
            CHECK (candidate_count >= 0);
    END IF;
END
$$;

-- Fail closed on incompatible legacy pipeline manifest constraints. Never
-- rewrite legacy rows or drop a constraint while applying schema.sql.
DO $$
DECLARE
    constraint_def TEXT;
    normalized_constraint TEXT;
BEGIN
    FOR constraint_def IN
        SELECT pg_get_constraintdef(oid)
        FROM pg_constraint
        WHERE conrelid = 'horizon_gt_features.pipeline_runs'::regclass
          AND contype = 'c'
    LOOP
        -- Remove whitespace only. Parentheses encode CHECK semantics and must
        -- remain part of the compatibility comparison.
        normalized_constraint := regexp_replace(lower(constraint_def), '[[:space:]]', '', 'g');
        IF position('completed_at' IN constraint_def) > 0 AND normalized_constraint <>
           'check((((status=''incomplete''::text)and(completed_atisnull))or((status=''complete''::text)and(completed_atisnotnull))))' THEN
            RAISE EXCEPTION 'Incompatible legacy pipeline_runs completion constraint (%); migration required before applying Horizon schema', constraint_def;
        END IF;
        IF position('completed_at' IN constraint_def) = 0
           AND position('status' IN constraint_def) > 0 AND normalized_constraint NOT IN (
            'check((status=any(array[''incomplete''::text,''complete''::text])))',
            'check((status=any(array[''complete''::text,''incomplete''::text])))'
        ) THEN
            RAISE EXCEPTION 'Incompatible legacy pipeline_runs status constraint (%); migration required before applying Horizon schema', constraint_def;
        END IF;
    END LOOP;
    IF EXISTS (SELECT 1 FROM horizon_gt_features.pipeline_runs WHERE status NOT IN ('incomplete','complete')) THEN
        RAISE EXCEPTION 'Legacy pipeline_runs contains noncanonical status values; migration required before applying Horizon schema';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'horizon_gt_features.pipeline_runs'::regclass
          AND conname = 'pipeline_runs_status_allowed_check'
    ) THEN
        ALTER TABLE horizon_gt_features.pipeline_runs
            ADD CONSTRAINT pipeline_runs_status_allowed_check
            CHECK (status IN ('incomplete', 'complete'));
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'horizon_gt_features.pipeline_runs'::regclass
          AND conname = 'pipeline_runs_completion_check'
    ) THEN
        ALTER TABLE horizon_gt_features.pipeline_runs
            ADD CONSTRAINT pipeline_runs_completion_check
            CHECK ((status = 'incomplete' AND completed_at IS NULL) OR
                   (status = 'complete' AND completed_at IS NOT NULL));
    END IF;
END
$$;

DO $$
DECLARE
    pk_columns TEXT[];
BEGIN
    SELECT array_agg(a.attname ORDER BY keys.ordinality)
    INTO pk_columns
    FROM pg_constraint c
    CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS keys(attnum, ordinality)
    JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = keys.attnum
    WHERE c.conrelid = 'horizon_gt_features.pr_linked_commit_messages'::regclass
      AND c.contype = 'p';
    IF pk_columns IS NULL THEN
        IF EXISTS (
            SELECT 1
            FROM horizon_gt_features.pr_linked_commit_messages
            WHERE dagster_run_id IS NULL OR organization IS NULL OR repository IS NULL
               OR pull_request_number IS NULL OR commit_sha IS NULL
        ) OR EXISTS (
            SELECT 1 FROM horizon_gt_features.pr_linked_commit_messages
            GROUP BY dagster_run_id, organization, repository, pull_request_number, commit_sha
            HAVING count(*) > 1
        ) THEN
            RAISE EXCEPTION 'Legacy PR-linked commit table cannot safely add its expected primary key; migration required before applying Horizon schema';
        END IF;
        ALTER TABLE horizon_gt_features.pr_linked_commit_messages
            ADD CONSTRAINT pr_linked_commit_messages_run_pkey
            PRIMARY KEY (dagster_run_id, organization, repository, pull_request_number, commit_sha);
    ELSIF pk_columns <> ARRAY['dagster_run_id','organization','repository','pull_request_number','commit_sha']::TEXT[] THEN
        RAISE EXCEPTION 'Incompatible legacy PR-linked commit primary key (%); migration required before applying Horizon schema', pk_columns;
    END IF;
END
$$;

CREATE INDEX IF NOT EXISTS pr_linked_commit_messages_run_idx
    ON horizon_gt_features.pr_linked_commit_messages (dagster_run_id, organization, repository);
CREATE INDEX IF NOT EXISTS pr_linked_commit_messages_member_idx
    ON horizon_gt_features.pr_linked_commit_messages (dagster_run_id, authentik_user_pk)
    WHERE authentik_user_pk IS NOT NULL;

-- T1.1: project roster and Gitea pull request source tables. Latest-state:
-- upserted by primary key on every ingest, never appended.
CREATE TABLE IF NOT EXISTS horizon_gt_features.projects (
    project_pk TEXT PRIMARY KEY, season_type TEXT NOT NULL, season_year INT NOT NULL,
    name TEXT NOT NULL, gitea_org TEXT NOT NULL, friendly_name TEXT NOT NULL,
    window_start DATE NOT NULL, window_end DATE NOT NULL, archived BOOLEAN NOT NULL,
    retrieved_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS projects_season_idx
    ON horizon_gt_features.projects (season_type, season_year);

CREATE TABLE IF NOT EXISTS horizon_gt_features.project_members (
    project_pk TEXT REFERENCES horizon_gt_features.projects, authentik_user_pk TEXT,
    username TEXT, email TEXT, display_name TEXT, roles TEXT[] NOT NULL,
    role_titles JSONB NOT NULL, tenure_semesters INT NOT NULL, role_mapping_version TEXT NOT NULL,
    retrieved_at TIMESTAMPTZ NOT NULL, PRIMARY KEY (project_pk, authentik_user_pk)
);
CREATE INDEX IF NOT EXISTS project_members_member_idx
    ON horizon_gt_features.project_members (authentik_user_pk);

CREATE TABLE IF NOT EXISTS horizon_gt_features.project_repositories (
    project_pk TEXT, organization TEXT, repository TEXT, default_branch TEXT,
    retrieved_at TIMESTAMPTZ, PRIMARY KEY (organization, repository)
);
CREATE INDEX IF NOT EXISTS project_repositories_project_idx
    ON horizon_gt_features.project_repositories (project_pk);
-- 2026-12-04: how each repository was found: 'org' (the project's Gitea org), 'discovered'
-- (a personal repository whose owner and collaborators are mostly the project's members) or
-- 'configured' (pipeline/project_repositories.yaml).
ALTER TABLE horizon_gt_features.project_repositories
    ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'org';

CREATE TABLE IF NOT EXISTS horizon_gt_features.gitea_pull_requests (
    organization TEXT, repository TEXT, number BIGINT, title TEXT NOT NULL, body TEXT NOT NULL,
    author_login TEXT NOT NULL, author_pk TEXT, state TEXT NOT NULL CHECK (state IN ('open','closed')),
    merged BOOLEAN NOT NULL, created_at TIMESTAMPTZ NOT NULL, merged_at TIMESTAMPTZ, closed_at TIMESTAMPTZ,
    base_branch TEXT, head_branch TEXT, html_url TEXT NOT NULL, retrieved_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization, repository, number)
);
CREATE INDEX IF NOT EXISTS gitea_pull_requests_author_idx
    ON horizon_gt_features.gitea_pull_requests (author_pk) WHERE author_pk IS NOT NULL;

CREATE TABLE IF NOT EXISTS horizon_gt_features.gitea_pr_reviews (
    organization TEXT, repository TEXT, pr_number BIGINT, review_id BIGINT,
    reviewer_login TEXT NOT NULL, reviewer_pk TEXT, state TEXT NOT NULL, submitted_at TIMESTAMPTZ,
    retrieved_at TIMESTAMPTZ NOT NULL, PRIMARY KEY (organization, repository, pr_number, review_id)
);
CREATE INDEX IF NOT EXISTS gitea_pr_reviews_reviewer_idx
    ON horizon_gt_features.gitea_pr_reviews (reviewer_pk) WHERE reviewer_pk IS NOT NULL;

CREATE TABLE IF NOT EXISTS horizon_gt_features.gitea_pr_review_requests (
    organization TEXT, repository TEXT, pr_number BIGINT, event_id BIGINT,
    requested_login TEXT NOT NULL, requested_pk TEXT, requested_at TIMESTAMPTZ NOT NULL,
    retrieved_at TIMESTAMPTZ NOT NULL, PRIMARY KEY (organization, repository, pr_number, event_id)
);

-- T2.6 latest default-branch commit history and current co-author roster.
CREATE TABLE IF NOT EXISTS horizon_gt_features.git_commits (
    organization TEXT NOT NULL, repository TEXT NOT NULL, commit_sha TEXT NOT NULL,
    parent_shas TEXT[] NOT NULL, author_name TEXT NOT NULL, author_email TEXT NOT NULL,
    authentik_user_pk TEXT,
    identity_resolution TEXT NOT NULL CHECK (identity_resolution IN ('directory_email','ambiguous_email','unmatched')),
    authored_at TIMESTAMPTZ NOT NULL, committer_name TEXT NOT NULL, committer_email TEXT NOT NULL,
    committed_at TIMESTAMPTZ NOT NULL, subject TEXT NOT NULL,
    files_changed INTEGER NOT NULL, lines_added INTEGER NOT NULL, lines_deleted INTEGER NOT NULL,
    eligible_lines_added INTEGER NOT NULL, eligible_lines_deleted INTEGER NOT NULL,
    on_default_branch BOOLEAN NOT NULL, first_seen_run_id TEXT NOT NULL, last_seen_run_id TEXT NOT NULL,
    PRIMARY KEY (organization, repository, commit_sha)
);
CREATE INDEX IF NOT EXISTS git_commits_member_idx
    ON horizon_gt_features.git_commits (authentik_user_pk, authored_at);
-- Text documents (README, docs) on the default branch, as of the last pool run. Private: they are
-- background for SOW matching prompts and are never published.
CREATE TABLE IF NOT EXISTS horizon_gt_features.repository_documents (
    organization TEXT NOT NULL, repository TEXT NOT NULL, path TEXT NOT NULL,
    content TEXT NOT NULL, run_id TEXT NOT NULL, retrieved_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (organization, repository, path)
);
-- Commit emails a person linked to a member (scripts/identities.py). Private: holds personal addresses.
CREATE TABLE IF NOT EXISTS horizon_gt_features.git_identity_links (
    author_email TEXT PRIMARY KEY CHECK (author_email = lower(author_email) AND author_email <> ''),
    authentik_user_pk TEXT NOT NULL, set_by TEXT NOT NULL, set_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS horizon_gt_features.git_commit_coauthors (
    organization TEXT NOT NULL, repository TEXT NOT NULL, commit_sha TEXT NOT NULL,
    coauthor_name TEXT NOT NULL, coauthor_email TEXT NOT NULL, authentik_user_pk TEXT,
    identity_resolution TEXT NOT NULL CHECK (identity_resolution IN ('directory_email','ambiguous_email','unmatched')),
    PRIMARY KEY (organization, repository, commit_sha, coauthor_email),
    FOREIGN KEY (organization, repository, commit_sha)
      REFERENCES horizon_gt_features.git_commits ON DELETE CASCADE
);
ALTER TABLE horizon_gt_features.git_identity_mapping
    ADD COLUMN IF NOT EXISTS git_commit_count BIGINT NOT NULL DEFAULT 0;
CREATE OR REPLACE VIEW horizon_gt_features.member_commit_activity AS
WITH credited AS (
    SELECT g.organization,g.repository,g.commit_sha,g.authentik_user_pk,'author'::text AS credit,
           g.authored_at AS activity_at,'default_branch'::text AS source,
           g.eligible_lines_added+g.eligible_lines_deleted AS eligible_lines_changed, 0 AS priority
      FROM horizon_gt_features.git_commits g
     WHERE g.on_default_branch AND g.authentik_user_pk IS NOT NULL
    UNION ALL
    SELECT c.organization,c.repository,c.commit_sha,c.authentik_user_pk,'co_author',g.authored_at,
           'default_branch',g.eligible_lines_added+g.eligible_lines_deleted,1
      FROM horizon_gt_features.git_commit_coauthors c
      JOIN horizon_gt_features.git_commits g USING (organization,repository,commit_sha)
     WHERE g.on_default_branch AND c.authentik_user_pk IS NOT NULL
    UNION ALL
    SELECT p.organization,p.repository,p.commit_sha,p.authentik_user_pk,'author',p.committed_at,
           'pr_branch',NULL::integer,2
      FROM (SELECT DISTINCT ON (organization,repository,commit_sha) *
              FROM horizon_gt_features.pr_linked_commit_messages
             ORDER BY organization,repository,commit_sha,(authentik_user_pk IS NULL)) p
     WHERE p.authentik_user_pk IS NOT NULL
       AND NOT EXISTS (SELECT 1 FROM horizon_gt_features.git_commits g
                        WHERE g.organization=p.organization AND g.repository=p.repository
                          AND g.commit_sha=p.commit_sha AND g.on_default_branch)
), dedup AS (
    SELECT DISTINCT ON (organization,repository,commit_sha,authentik_user_pk)
           organization,repository,commit_sha,authentik_user_pk,credit,activity_at,source,eligible_lines_changed
      FROM credited
     ORDER BY organization,repository,commit_sha,authentik_user_pk,priority
)
SELECT * FROM dedup;

-- T7.2: prepare only an empty namespace; feature publishers own read-model tables.
CREATE SCHEMA IF NOT EXISTS horizon_api;

-- T6.2 immutable publication metadata: publishers insert this in the same
-- transaction as serving rows and the publication pointer. Historical rows
-- remain available for API run selection and freshness metadata.
CREATE TABLE IF NOT EXISTS horizon_api.publication_runs (
    domain TEXT NOT NULL,
    run_id TEXT NOT NULL,
    season_type TEXT NOT NULL,
    season_year INTEGER NOT NULL,
    as_of TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (domain, run_id)
);
CREATE INDEX IF NOT EXISTS publication_runs_season_history_idx
    ON horizon_api.publication_runs (domain, season_type, season_year, published_at DESC);

-- T4.5 published ranking read models. The pipeline is the only writer; the
-- current T7.2 grant block below exposes these rows to the existing anon reader.
CREATE TABLE IF NOT EXISTS horizon_api.ranking_leaderboard (
    ranking_run_id UUID NOT NULL,
    season_type TEXT NOT NULL,
    season_year INT NOT NULL,
    as_of TIMESTAMPTZ NOT NULL,
    authentik_user_pk TEXT NOT NULL,
    project_pk TEXT NOT NULL,
    display_name TEXT NOT NULL,
    project_name TEXT NOT NULL,
    role TEXT NOT NULL,
    comparison_group TEXT NOT NULL,
    comparison_group_label TEXT NOT NULL,
    status TEXT NOT NULL,
    overall_score DOUBLE PRECISION,
    coverage DOUBLE PRECISION NOT NULL,
    rank_in_group INT,
    ranked_in_group INT,
    tenure_semesters INT NOT NULL,
    bucket_scores JSONB NOT NULL,
    file_type_evidence JSONB NOT NULL DEFAULT '{"schemaVersion":"language-extensions-v1","status":"unavailable","missingReason":"legacy_snapshot","extensionCounts":{},"totalEligibleSourceLines":null}'::jsonb,
    PRIMARY KEY (ranking_run_id, authentik_user_pk, project_pk)
);
CREATE INDEX IF NOT EXISTS ranking_leaderboard_list
    ON horizon_api.ranking_leaderboard
       (ranking_run_id, role, comparison_group, status, rank_in_group);
CREATE INDEX IF NOT EXISTS ranking_leaderboard_member
    ON horizon_api.ranking_leaderboard (authentik_user_pk, as_of DESC);
ALTER TABLE horizon_api.ranking_leaderboard ADD COLUMN IF NOT EXISTS file_type_evidence JSONB NOT NULL DEFAULT '{"schemaVersion":"language-extensions-v1","status":"unavailable","missingReason":"legacy_snapshot","extensionCounts":{},"totalEligibleSourceLines":null}'::jsonb;

CREATE TABLE IF NOT EXISTS horizon_api.ranking_member_detail (
    ranking_run_id UUID NOT NULL,
    authentik_user_pk TEXT NOT NULL,
    project_pk TEXT NOT NULL,
    document JSONB NOT NULL,
    PRIMARY KEY (ranking_run_id, authentik_user_pk, project_pk)
);

-- Anonymous access is limited to the known published API read models. This
-- block skips missing tables and the anon role rather than fabricating either.
-- Track 4 member ranking. Two layers:
--   horizon_ranking is the calculation layer: normalized, one row per run per
--   fact, written while a ranking run is in progress and read only by the
--   pipeline. Every run is kept for history; volumes stay under 100k rows a
--   semester, so nothing is partitioned.
--   horizon_api is the serving layer: read models written only at publish time
--   and read by the Horizon API. Its shapes are a contract with Track 6.
-- The public read allowlist and read-only grants are applied below by the
-- current T7.2 schema block; calculation tables remain private.

CREATE SCHEMA IF NOT EXISTS horizon_ranking;

CREATE TABLE IF NOT EXISTS horizon_ranking.rubric_versions (
    rubric_version TEXT PRIMARY KEY,
    definition JSONB NOT NULL,
    definition_sha256 TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- dagster_run_id is unique so re-running the same Dagster run reuses its row.
-- source_runs maps "org/repo" to the pipeline_runs.run_id used for that repo;
-- project_run_id is the Track 5 run published for delivery metrics.
CREATE TABLE IF NOT EXISTS horizon_ranking.ranking_runs (
    ranking_run_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    dagster_run_id TEXT NOT NULL UNIQUE,
    season_type TEXT NOT NULL CHECK (season_type IN ('FALL', 'SPRING')),
    season_year INT NOT NULL,
    as_of TIMESTAMPTZ NOT NULL,
    rubric_version TEXT NOT NULL REFERENCES horizon_ranking.rubric_versions,
    role_mapping_version TEXT NOT NULL,
    project_run_id TEXT,
    source_runs JSONB NOT NULL,
    selection_evidence JSONB NOT NULL DEFAULT '{}',
    snapshot_complete BOOLEAN NOT NULL DEFAULT false,
    status TEXT NOT NULL CHECK (status IN ('running', 'scored', 'published', 'failed')),
    failure_reason TEXT,
    is_final BOOLEAN NOT NULL DEFAULT false,
    finalized_by TEXT,
    finalized_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
ALTER TABLE horizon_ranking.ranking_runs
    ADD COLUMN IF NOT EXISTS selection_evidence JSONB NOT NULL DEFAULT '{}';
ALTER TABLE horizon_ranking.ranking_runs
    ADD COLUMN IF NOT EXISTS snapshot_complete BOOLEAN NOT NULL DEFAULT false;
CREATE UNIQUE INDEX IF NOT EXISTS ranking_runs_one_final
    ON horizon_ranking.ranking_runs (season_type, season_year) WHERE is_final;
CREATE INDEX IF NOT EXISTS ranking_runs_season
    ON horizon_ranking.ranking_runs (season_type, season_year, as_of DESC);

-- Per-project rubric switches, set by the exec board. A project is already
-- season-specific, and a project with no row keeps every bucket on. When
-- engineers_review_prs is false, the engineer review_collaboration bucket is
-- excluded and its weight is split equally over the other engineer buckets.
-- No foreign key to horizon_gt_features.projects: that table belongs to T1.1.
CREATE TABLE IF NOT EXISTS horizon_ranking.project_review_settings (
    project_pk TEXT PRIMARY KEY,
    engineers_review_prs BOOLEAN NOT NULL,
    updated_by TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- comparison_group is 'project:<project_pk>:engineer' or 'club:tech_lead'.
-- excluded_buckets snapshots the buckets project_review_settings switched off
-- for this member when the run started.
CREATE TABLE IF NOT EXISTS horizon_ranking.ranked_members (
    ranking_run_id UUID REFERENCES horizon_ranking.ranking_runs ON DELETE CASCADE,
    authentik_user_pk TEXT,
    project_pk TEXT,
    role TEXT NOT NULL CHECK (role IN ('engineer', 'tech_lead')),
    display_name TEXT NOT NULL,
    role_title TEXT,
    project_name TEXT NOT NULL,
    comparison_group TEXT NOT NULL,
    tenure_semesters INT NOT NULL,
    window_start DATE NOT NULL,
    window_end DATE NOT NULL,
    file_type_evidence JSONB NOT NULL DEFAULT '{"schemaVersion":"language-extensions-v1","status":"unavailable","missingReason":"legacy_snapshot","extensionCounts":{},"totalEligibleSourceLines":null}'::jsonb,
    PRIMARY KEY (ranking_run_id, authentik_user_pk, project_pk)
);
ALTER TABLE horizon_ranking.ranked_members ADD COLUMN IF NOT EXISTS file_type_evidence JSONB NOT NULL DEFAULT '{"schemaVersion":"language-extensions-v1","status":"unavailable","missingReason":"legacy_snapshot","extensionCounts":{},"totalEligibleSourceLines":null}'::jsonb;
ALTER TABLE horizon_ranking.ranked_members
    ADD COLUMN IF NOT EXISTS excluded_buckets TEXT[] NOT NULL DEFAULT '{}';

-- Long format, one row per member per metric per run, so a new metric needs
-- no migration. A missing value is NULL with a reason, never 0. percentile is
-- set by scoring with the metric's direction already applied; evidence holds
-- small ids, counts and links, never raw survey answers.
CREATE TABLE IF NOT EXISTS horizon_ranking.metric_values (
    ranking_run_id UUID,
    authentik_user_pk TEXT,
    project_pk TEXT,
    bucket_key TEXT NOT NULL,
    metric_key TEXT NOT NULL,
    raw_value DOUBLE PRECISION,
    missing_reason TEXT,
    percentile DOUBLE PRECISION CHECK (percentile BETWEEN 0 AND 100),
    group_size INT,
    evidence JSONB NOT NULL DEFAULT '{}',
    PRIMARY KEY (ranking_run_id, authentik_user_pk, project_pk, metric_key),
    FOREIGN KEY (ranking_run_id, authentik_user_pk, project_pk)
        REFERENCES horizon_ranking.ranked_members ON DELETE CASCADE,
    CHECK (raw_value IS NOT NULL OR missing_reason IS NOT NULL)
);

-- One row per ranked member per run. Bucket scores and the explanation are
-- always read together and never filtered on, so they live inline as JSONB.
-- overall_score is NULL unless status = 'ranked'.
CREATE TABLE IF NOT EXISTS horizon_ranking.member_scores (
    ranking_run_id UUID,
    authentik_user_pk TEXT,
    project_pk TEXT,
    buckets JSONB NOT NULL,
    overall_score DOUBLE PRECISION CHECK (overall_score BETWEEN 0 AND 100),
    coverage DOUBLE PRECISION NOT NULL CHECK (coverage BETWEEN 0 AND 1),
    status TEXT NOT NULL CHECK (status IN ('ranked', 'insufficient_data', 'group_too_small')),
    rank_in_group INT,
    ranked_in_group INT,
    explanation JSONB,
    PRIMARY KEY (ranking_run_id, authentik_user_pk, project_pk),
    FOREIGN KEY (ranking_run_id, authentik_user_pk, project_pk)
        REFERENCES horizon_ranking.ranked_members ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS member_scores_member_history
    ON horizon_ranking.member_scores (authentik_user_pk, ranking_run_id);

-- T4.6: what produced member_scores.explanation. A later run whose member has
-- the same input_sha256 and prompt_version copies the explanation.
ALTER TABLE horizon_ranking.member_scores ADD COLUMN IF NOT EXISTS explanation_model TEXT;
ALTER TABLE horizon_ranking.member_scores ADD COLUMN IF NOT EXISTS prompt_version TEXT;
ALTER TABLE horizon_ranking.member_scores ADD COLUMN IF NOT EXISTS input_sha256 TEXT;
CREATE INDEX IF NOT EXISTS member_scores_explanation_cache
    ON horizon_ranking.member_scores (input_sha256, prompt_version);

-- Written by the T4.6 CLI and the T6.7 API.
CREATE TABLE IF NOT EXISTS horizon_ranking.calibration_notes (
    note_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    ranking_run_id UUID NOT NULL REFERENCES horizon_ranking.ranking_runs,
    authentik_user_pk TEXT NOT NULL,
    project_pk TEXT NOT NULL,
    reviewer_pk TEXT NOT NULL,
    agrees BOOLEAN NOT NULL,
    comment TEXT NOT NULL,
    suggested_change JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE SCHEMA IF NOT EXISTS horizon_api;

-- The website always reads the run named here. Publishing a new run upserts
-- this row in the same transaction that writes the read models (T4.5, T5.8).
-- run_id is ranking_run_id::text or a Track 5 project run_id.
CREATE TABLE IF NOT EXISTS horizon_api.publications (
    domain TEXT NOT NULL CHECK (domain IN ('ranking', 'ranking_final', 'projects')),
    season_type TEXT NOT NULL,
    season_year INT NOT NULL,
    run_id TEXT NOT NULL,
    as_of TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    previous_run_id TEXT,
    PRIMARY KEY (domain, season_type, season_year)
);



-- T5.3: project calculation runs and private source SOW breakdowns. The source
-- document key is immutable; an executive replacement with a new source ID
-- deactivates (but retains) the old row and all of its breakdown/task history.
CREATE SCHEMA IF NOT EXISTS horizon_projects;
-- Imported source files are private. The public API schema receives grants only
-- for explicitly allowlisted read models below.
CREATE TABLE IF NOT EXISTS horizon_projects.sow_files (
    season_type TEXT NOT NULL CHECK (season_type IN ('FALL', 'SPRING')),
    season_year INT NOT NULL,
    gitea_org TEXT NOT NULL,
    project_name TEXT,
    file_name TEXT NOT NULL,
    content_type TEXT NOT NULL,
    sha256 TEXT NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    uploaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    content BYTEA NOT NULL,
    PRIMARY KEY (season_type, season_year, gitea_org)
);
REVOKE ALL ON TABLE horizon_projects.sow_files FROM PUBLIC;
CREATE TABLE IF NOT EXISTS horizon_projects.project_runs (
    run_id TEXT PRIMARY KEY,
    season_type TEXT NOT NULL CHECK (season_type IN ('FALL', 'SPRING')),
    season_year INT NOT NULL,
    as_of TIMESTAMPTZ NOT NULL,
    source_runs JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL CHECK (status IN ('running', 'computed', 'published', 'failed')),
    failure_reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
ALTER TABLE horizon_projects.project_runs
    ADD COLUMN IF NOT EXISTS pool_run_id UUID;
-- T5.9 owns these additive, private provenance fields for the staged
-- risk → findings → health contract. T5.8 reuses them; it must not add copies.
ALTER TABLE horizon_projects.project_runs
    ADD COLUMN IF NOT EXISTS health_baseline_run_id TEXT,
    ADD COLUMN IF NOT EXISTS health_baseline_frozen_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS analysis_input_sha256 TEXT,
    ADD COLUMN IF NOT EXISTS findings_manifest JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS analysis_payload JSONB;
CREATE INDEX IF NOT EXISTS project_runs_season_idx
    ON horizon_projects.project_runs (season_type, season_year, as_of DESC);

-- T5.5/T5.6/T5.7 share a long-format, feature-key-scoped metric table.
-- Retrying one feature must preserve every other feature's keys for this run.
CREATE TABLE IF NOT EXISTS horizon_projects.project_metrics (
    run_id TEXT NOT NULL REFERENCES horizon_projects.project_runs(run_id),
    project_pk TEXT NOT NULL,
    week_start DATE NOT NULL,
    metric_key TEXT NOT NULL,
    value DOUBLE PRECISION,
    missing_reason TEXT,
    evidence JSONB NOT NULL DEFAULT '{}',
    PRIMARY KEY (run_id,project_pk,week_start,metric_key),
    CHECK ((value IS NULL) = (missing_reason IS NOT NULL)),
    CHECK (value IS NULL OR (value >= 0 AND value NOT IN ('NaN'::float8,'Infinity'::float8,'-Infinity'::float8)))
);
CREATE INDEX IF NOT EXISTS project_metrics_project_week_idx
    ON horizon_projects.project_metrics (project_pk,week_start,metric_key,run_id);

CREATE TABLE IF NOT EXISTS horizon_projects.sow_documents (
    sow_id TEXT PRIMARY KEY,
    project_pk TEXT NOT NULL,
    season_type TEXT NOT NULL CHECK (season_type IN ('FALL', 'SPRING')),
    season_year INT NOT NULL,
    file_name TEXT NOT NULL,
    content_type TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    uploaded_by_pk TEXT NOT NULL,
    uploaded_at TIMESTAMPTZ NOT NULL,
    retrieved_at TIMESTAMPTZ NOT NULL,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    last_seen_fetch_run_id TEXT NOT NULL DEFAULT 'legacy-unproven'
);
CREATE UNIQUE INDEX IF NOT EXISTS sow_documents_one_current_per_project_season
    ON horizon_projects.sow_documents (project_pk, season_type, season_year)
    WHERE is_current;
CREATE INDEX IF NOT EXISTS sow_documents_fetch_idx
    ON horizon_projects.sow_documents (last_seen_fetch_run_id);

-- Failed structured responses are retained as diagnostics but do not occupy
-- the exact cache key; the next run can retry. Completed output is immutable.
CREATE TABLE IF NOT EXISTS horizon_projects.sow_breakdowns (
    breakdown_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sow_id TEXT NOT NULL REFERENCES horizon_projects.sow_documents (sow_id),
    sha256 TEXT NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    model TEXT NOT NULL,
    prompt_version TEXT NOT NULL,
    warnings JSONB NOT NULL DEFAULT '[]'::jsonb,
    raw_output JSONB,
    status TEXT NOT NULL DEFAULT 'complete' CHECK (status IN ('complete', 'failed')),
    failure_reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK ((status = 'complete' AND raw_output IS NOT NULL AND failure_reason IS NULL)
        OR (status = 'failed' AND failure_reason IS NOT NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS sow_breakdowns_completed_cache_idx
    ON horizon_projects.sow_breakdowns (sow_id, sha256, prompt_version)
    WHERE status = 'complete';
CREATE INDEX IF NOT EXISTS sow_breakdowns_history_idx
    ON horizon_projects.sow_breakdowns (sow_id, created_at DESC);

-- The SOW breakdown runs once per semester (product decision 2026-12-24); progress for the rest
-- of the semester is measured against those tasks. The first project run of a season pins the
-- breakdown prompt version, so a later prompt change applies to the next semester only.
-- scripts/sow_freeze.py is the explicit admin override.
CREATE TABLE IF NOT EXISTS horizon_projects.sow_breakdown_seasons (
    season_type TEXT NOT NULL CHECK (season_type IN ('FALL', 'SPRING')),
    season_year INT NOT NULL,
    prompt_version TEXT NOT NULL,
    pinned_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    pinned_by TEXT NOT NULL DEFAULT 'first-project-run',
    PRIMARY KEY (season_type, season_year)
);
REVOKE ALL ON TABLE horizon_projects.sow_breakdown_seasons FROM PUBLIC;

-- The season's pinned breakdown prompt, or the code's current version before the first run.
CREATE OR REPLACE FUNCTION horizon_projects.breakdown_prompt_version(
    p_season_type TEXT, p_season_year INT, p_default TEXT) RETURNS TEXT
LANGUAGE sql STABLE AS $$
    SELECT coalesce((SELECT prompt_version FROM horizon_projects.sow_breakdown_seasons
                      WHERE season_type = p_season_type AND season_year = p_season_year), p_default)
$$;

-- A revised SOW file for a project that already has a breakdown this semester is held, not
-- made current: the semester keeps its first task list. An admin accepts a revision with
-- scripts/sow_freeze.py; the next pool run then makes it current and the next signals run breaks
-- it down.
CREATE TABLE IF NOT EXISTS horizon_projects.sow_revisions (
    season_type TEXT NOT NULL CHECK (season_type IN ('FALL', 'SPRING')),
    season_year INT NOT NULL,
    project_pk TEXT NOT NULL,
    pending_sha256 TEXT NOT NULL CHECK (pending_sha256 ~ '^[0-9a-f]{64}$'),
    pending_sow_id TEXT NOT NULL,
    pending_file_name TEXT NOT NULL,
    held_sow_id TEXT NOT NULL,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    accepted_at TIMESTAMPTZ,
    accepted_by TEXT,
    applied_at TIMESTAMPTZ,
    PRIMARY KEY (season_type, season_year, project_pk, pending_sha256)
);
REVOKE ALL ON TABLE horizon_projects.sow_revisions FROM PUBLIC;

CREATE TABLE IF NOT EXISTS horizon_projects.sow_tasks (
    task_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    breakdown_id UUID NOT NULL REFERENCES horizon_projects.sow_breakdowns (breakdown_id),
    project_pk TEXT NOT NULL,
    task_key TEXT NOT NULL,
    title TEXT NOT NULL,
    description TEXT NOT NULL,
    acceptance_criteria TEXT NOT NULL,
    deliverable_type TEXT NOT NULL CHECK (deliverable_type IN ('code', 'design', 'documentation', 'research', 'other')),
    milestone TEXT,
    due_date DATE,
    due_date_source TEXT NOT NULL CHECK (due_date_source IN ('stated', 'inferred', 'none')),
    source_ref TEXT NOT NULL,
    sort_order INT NOT NULL,
    assignee_pks TEXT[] NOT NULL DEFAULT '{}',
    assignee_evidence JSONB NOT NULL DEFAULT '[]'::jsonb,
    UNIQUE (breakdown_id, task_key)
);
CREATE INDEX IF NOT EXISTS sow_tasks_project_idx
    ON horizon_projects.sow_tasks (project_pk, breakdown_id);
-- 2026-12-03 (sow-breakdown-v3): when a SOW states no date, due_date holds Horizon's
-- recommended pace on the UMD calendar; due_date_source still says what the SOW states.
ALTER TABLE horizon_projects.sow_tasks
    ADD COLUMN IF NOT EXISTS schedule_basis TEXT NOT NULL DEFAULT 'sow'
        CHECK (schedule_basis IN ('sow', 'recommended_pace'));
ALTER TABLE horizon_projects.sow_tasks ADD COLUMN IF NOT EXISTS schedule_note TEXT;

CREATE TABLE IF NOT EXISTS horizon_projects.sow_task_matches (
    run_id TEXT NOT NULL REFERENCES horizon_projects.project_runs(run_id),
    task_id UUID NOT NULL REFERENCES horizon_projects.sow_tasks(task_id),
    organization TEXT NOT NULL,
    repository TEXT NOT NULL,
    pr_number BIGINT NOT NULL CHECK (pr_number > 0),
    confidence TEXT NOT NULL CHECK (confidence IN ('high','medium','low')),
    reason TEXT NOT NULL,
    PRIMARY KEY (run_id,task_id,organization,repository,pr_number)
);
CREATE INDEX IF NOT EXISTS sow_task_matches_task_idx
    ON horizon_projects.sow_task_matches (task_id,run_id);

-- Direct commits (on the default branch, in no pull request) as a second kind of task evidence,
-- for teams that push without PRs (product decision 2026-12-24). A linked commit counts like a
-- merged pull request as of its commit time.
CREATE TABLE IF NOT EXISTS horizon_projects.sow_task_commit_matches (
    run_id TEXT NOT NULL REFERENCES horizon_projects.project_runs(run_id),
    task_id UUID NOT NULL REFERENCES horizon_projects.sow_tasks(task_id),
    organization TEXT NOT NULL,
    repository TEXT NOT NULL,
    commit_sha TEXT NOT NULL,
    committed_at TIMESTAMPTZ NOT NULL,
    confidence TEXT NOT NULL CHECK (confidence IN ('high','medium','low')),
    reason TEXT NOT NULL,
    PRIMARY KEY (run_id,task_id,organization,repository,commit_sha)
);
CREATE INDEX IF NOT EXISTS sow_task_commit_matches_task_idx
    ON horizon_projects.sow_task_commit_matches (task_id,run_id);
REVOKE ALL ON TABLE horizon_projects.sow_task_commit_matches FROM PUBLIC;

CREATE TABLE IF NOT EXISTS horizon_projects.sow_task_status (
    run_id TEXT NOT NULL REFERENCES horizon_projects.project_runs(run_id),
    task_id UUID NOT NULL REFERENCES horizon_projects.sow_tasks(task_id),
    as_of TIMESTAMPTZ NOT NULL,
    completion TEXT NOT NULL CHECK (completion IN ('done','partial','not_done')),
    completion_value DOUBLE PRECISION NOT NULL CHECK (completion_value IN (0,0.5,1)),
    timeline_status TEXT NOT NULL CHECK (timeline_status IN ('done','in_progress','not_started','overdue')),
    evidence_state TEXT NOT NULL CHECK (evidence_state IN ('supported','uncertain','none')),
    completed_at TIMESTAMPTZ,
    owner_pks TEXT[] NOT NULL DEFAULT '{}',
    rationale TEXT NOT NULL,
    PRIMARY KEY (run_id,task_id),
    CHECK ((completion='done' AND completion_value=1 AND timeline_status='done')
        OR (completion='partial' AND completion_value=0.5 AND timeline_status IN ('in_progress','overdue'))
        OR (completion='not_done' AND completion_value=0 AND timeline_status IN ('not_started','overdue','in_progress'))),
    CHECK (completed_at IS NULL OR completion='done')
);

-- 2026-12-24 T5.4 judgment cache (private). One validated model judgment per
-- (prompt contract, task content, evidence content) pair, so unchanged inputs give the
-- same links every week with no model call. matched=FALSE rows are real "no link" answers.
-- evidence_kind is 'pull_request' today; direct commits will be another kind. The answering
-- model is recorded but is not part of the key (provider fallbacks must not invalidate it).
CREATE TABLE IF NOT EXISTS horizon_projects.sow_match_judgments (
    prompt_version TEXT NOT NULL,
    prompt_sha256 TEXT NOT NULL,            -- prompt text + tool schema + prompt_version
    evidence_kind TEXT NOT NULL,
    evidence_id TEXT NOT NULL,              -- pull_request: 'org/repo#number'
    evidence_sha256 TEXT NOT NULL,          -- identity, title, body, commit messages as sent
    task_sha256 TEXT NOT NULL,              -- key, title, description, acceptance, due date
    matched BOOLEAN NOT NULL,
    confidence TEXT CHECK (confidence IN ('high','medium','low')),
    reason TEXT,
    answered_model TEXT NOT NULL,
    requested_model TEXT NOT NULL,
    judged_run_id TEXT NOT NULL,
    judged_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (prompt_version, prompt_sha256, evidence_kind, evidence_id, evidence_sha256, task_sha256),
    CHECK ((matched AND confidence IS NOT NULL AND reason IS NOT NULL)
        OR (NOT matched AND confidence IS NULL AND reason IS NULL))
);

-- Embeddings for retrieval in SOW matching, cached by the exact text that was embedded.
CREATE TABLE IF NOT EXISTS horizon_projects.text_embeddings (
    content_sha256 TEXT NOT NULL,
    model TEXT NOT NULL,
    embedding REAL[] NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (content_sha256, model)
);

-- T5.9 private, reviewable model suggestions. There are deliberately no rows
-- for a valid zero-findings result or a proven no-SOW project; completion is
-- recorded per project in project_runs.findings_manifest instead.
CREATE TABLE IF NOT EXISTS horizon_projects.sow_findings (
    finding_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id TEXT REFERENCES horizon_projects.project_runs(run_id),
    project_pk TEXT NOT NULL,
    finding_type TEXT NOT NULL CHECK (finding_type IN
        ('milestone_risk','uncovered_scope','unplanned_work','evidence_gap','other')),
    severity TEXT NOT NULL CHECK (severity IN ('info','warning','critical')),
    summary TEXT NOT NULL,
    task_ids UUID[] NOT NULL DEFAULT '{}',
    pr_refs JSONB NOT NULL DEFAULT '[]'::jsonb,
    model TEXT NOT NULL,
    prompt_version TEXT NOT NULL,
    review_status TEXT NOT NULL DEFAULT 'open'
        CHECK (review_status IN ('open','accepted','dismissed')),
    reviewed_by TEXT,
    reviewed_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS sow_findings_run_project_idx
    ON horizon_projects.sow_findings (run_id, project_pk);

CREATE TABLE IF NOT EXISTS horizon_projects.sow_task_overrides (
    override_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id UUID NOT NULL REFERENCES horizon_projects.sow_tasks(task_id),
    completion TEXT CHECK (completion IN ('done','partial','not_done')),
    owner_pks TEXT[],
    reason TEXT NOT NULL,
    set_by_pk TEXT NOT NULL,
    set_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- FALSE when the work happened outside the repository: the answer holds for its own task, but it is not
-- shown to the model as an example, because it would teach crediting work without evidence.
ALTER TABLE horizon_projects.sow_task_overrides ADD COLUMN IF NOT EXISTS is_example BOOLEAN NOT NULL DEFAULT TRUE;
CREATE INDEX IF NOT EXISTS sow_task_overrides_latest_idx
    ON horizon_projects.sow_task_overrides (task_id,set_at DESC,override_id DESC);

-- T5.8 risk and health calculations remain private; publication is the only public write path.
CREATE TABLE IF NOT EXISTS horizon_projects.project_risk_flags (
    run_id TEXT NOT NULL REFERENCES horizon_projects.project_runs(run_id),
    project_pk TEXT NOT NULL,
    flag_key TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('info','warning','critical')),
    message TEXT NOT NULL,
    evidence JSONB NOT NULL,
    PRIMARY KEY (run_id,project_pk,flag_key)
);
CREATE TABLE IF NOT EXISTS horizon_projects.project_health (
    run_id TEXT NOT NULL REFERENCES horizon_projects.project_runs(run_id),
    project_pk TEXT NOT NULL,
    rubric_version TEXT NOT NULL,
    reporting_week DATE NOT NULL,
    health_score DOUBLE PRECISION,
    health_status TEXT NOT NULL CHECK (health_status IN ('on_track','at_risk','off_track','insufficient_data')),
    coverage DOUBLE PRECISION NOT NULL CHECK (coverage BETWEEN 0 AND 1),
    dimensions JSONB NOT NULL,
    PRIMARY KEY (run_id,project_pk),
    CHECK (health_score IS NULL OR (health_score BETWEEN 0 AND 100 AND health_score NOT IN ('NaN'::float8,'Infinity'::float8,'-Infinity'::float8)))
);
-- 2026-12-03: week-over-week project changes. One row per comparison per project per run:
-- health, SOW tasks and risk flags against the last published run from an earlier week
-- (baseline_run_id), and PR activity for the latest complete week against the week before.
-- Unchanged and zero comparisons are kept for analytics; notable marks the dashboard rows.
CREATE TABLE IF NOT EXISTS horizon_projects.project_weekly_changes (
    run_id TEXT NOT NULL REFERENCES horizon_projects.project_runs(run_id),
    project_pk TEXT NOT NULL,
    change_key TEXT NOT NULL,
    category TEXT NOT NULL CHECK (category IN ('baseline','health','delivery','risk','activity')),
    direction TEXT NOT NULL CHECK (direction IN ('improved','worsened','neutral')),
    week_start DATE NOT NULL,
    baseline_run_id TEXT,
    previous_value DOUBLE PRECISION,
    current_value DOUBLE PRECISION,
    delta DOUBLE PRECISION,
    notable BOOLEAN NOT NULL,
    priority INT NOT NULL,
    message TEXT NOT NULL,
    evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id,project_pk,change_key),
    CHECK (previous_value IS NULL OR previous_value NOT IN ('NaN'::float8,'Infinity'::float8,'-Infinity'::float8)),
    CHECK (current_value IS NULL OR current_value NOT IN ('NaN'::float8,'Infinity'::float8,'-Infinity'::float8))
);
CREATE INDEX IF NOT EXISTS project_weekly_changes_project_week_idx
    ON horizon_projects.project_weekly_changes (project_pk,week_start,change_key);
CREATE TABLE IF NOT EXISTS horizon_api.project_summaries (
    run_id TEXT NOT NULL, season_type TEXT NOT NULL, season_year INT NOT NULL, as_of TIMESTAMPTZ NOT NULL,
    project_pk TEXT NOT NULL, friendly_name TEXT NOT NULL, window_start DATE NOT NULL, window_end DATE NOT NULL,
    has_sow BOOLEAN NOT NULL, tasks_total INT NOT NULL, tasks_due INT NOT NULL, tasks_done INT NOT NULL,
    tasks_partial INT NOT NULL, tasks_overdue INT NOT NULL, percent_complete DOUBLE PRECISION NOT NULL,
    risk_counts JSONB NOT NULL, member_pks TEXT[] NOT NULL, leadership_pks TEXT[] NOT NULL,
    health_score DOUBLE PRECISION, health_status TEXT NOT NULL, health_coverage DOUBLE PRECISION NOT NULL,
    rubric_version TEXT NOT NULL, PRIMARY KEY (run_id,project_pk),
    CHECK (percent_complete BETWEEN 0 AND 1), CHECK (health_coverage BETWEEN 0 AND 1)
);
ALTER TABLE horizon_api.project_summaries
    ADD COLUMN IF NOT EXISTS health_score DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS health_status TEXT NOT NULL DEFAULT 'insufficient_data',
    ADD COLUMN IF NOT EXISTS health_coverage DOUBLE PRECISION NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS rubric_version TEXT NOT NULL DEFAULT 'project-health-v1';
CREATE INDEX IF NOT EXISTS project_summaries_members ON horizon_api.project_summaries USING GIN (member_pks);
CREATE TABLE IF NOT EXISTS horizon_api.project_detail (
    run_id TEXT NOT NULL, project_pk TEXT NOT NULL, document JSONB NOT NULL,
    PRIMARY KEY (run_id,project_pk)
);
CREATE TABLE IF NOT EXISTS horizon_api.project_sow_timeline (
    run_id TEXT NOT NULL, project_pk TEXT NOT NULL, document JSONB NOT NULL,
    PRIMARY KEY (run_id,project_pk)
);

-- Repository activity observed during source ingestion, retained per source run.
-- No branch names, issue contents, or member data are needed for the dashboard.
CREATE TABLE IF NOT EXISTS horizon_gt_features.repository_activity (
    dagster_run_id TEXT NOT NULL, organization TEXT NOT NULL, repository TEXT NOT NULL,
    retrieved_at TIMESTAMPTZ NOT NULL,
    open_prs INTEGER NOT NULL CHECK (open_prs >= 0),
    oldest_open_pr_at TIMESTAMPTZ,
    branches_ahead INTEGER CHECK (branches_ahead >= 0),
    open_issues INTEGER CHECK (open_issues >= 0),
    PRIMARY KEY (dagster_run_id, organization, repository),
    CHECK ((open_prs = 0) = (oldest_open_pr_at IS NULL)),
    CHECK (oldest_open_pr_at <= retrieved_at)
);
REVOKE ALL ON horizon_gt_features.repository_activity FROM PUBLIC;
ALTER TABLE horizon_gt_features.repository_activity ENABLE ROW LEVEL SECURITY;

-- Public copy of horizon_projects.project_weekly_changes, written by publish_projects in the
-- same transaction as the other project read models.
CREATE TABLE IF NOT EXISTS horizon_api.project_weekly_changes (
    run_id TEXT NOT NULL, project_pk TEXT NOT NULL, change_key TEXT NOT NULL, category TEXT NOT NULL,
    direction TEXT NOT NULL, week_start DATE NOT NULL, baseline_run_id TEXT,
    previous_value DOUBLE PRECISION, current_value DOUBLE PRECISION, delta DOUBLE PRECISION,
    notable BOOLEAN NOT NULL, priority INT NOT NULL, message TEXT NOT NULL,
    evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (run_id,project_pk,change_key)
);
CREATE INDEX IF NOT EXISTS api_project_weekly_changes_project_week_idx
    ON horizon_api.project_weekly_changes (project_pk,week_start);

CREATE SCHEMA IF NOT EXISTS horizon_api;
CREATE OR REPLACE VIEW horizon_api.pending_sow_task_overrides WITH (security_barrier=true) AS
SELECT o.override_id,o.task_id,t.project_pk,d.season_type,d.season_year,
       o.completion,o.owner_pks,o.reason,o.set_at
  FROM horizon_projects.sow_task_overrides o
  JOIN horizon_projects.sow_tasks t USING (task_id)
  JOIN horizon_projects.sow_breakdowns b USING (breakdown_id)
  JOIN horizon_projects.sow_documents d USING (sow_id);
REVOKE ALL ON TABLE horizon_api.pending_sow_task_overrides FROM PUBLIC;

DO $t72_public_reads$
DECLARE
    read_table TEXT;
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN
        GRANT USAGE ON SCHEMA horizon_api TO anon;
        FOREACH read_table IN ARRAY ARRAY[
            'publications', 'publication_runs', 'ranking_leaderboard', 'ranking_member_detail',
            'project_summaries', 'project_detail', 'project_sow_timeline',
            'pending_sow_task_overrides', 'project_weekly_changes'
        ] LOOP
            IF EXISTS (
                SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'horizon_api' AND c.relname = read_table
                  AND c.relkind IN ('r', 'p', 'v', 'm')
            ) THEN
                EXECUTE format(
                    'REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON TABLE horizon_api.%I FROM anon',
                    read_table
                );
                EXECUTE format('GRANT SELECT ON TABLE horizon_api.%I TO anon', read_table);
                IF EXISTS (
                    SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'horizon_api' AND c.relname = read_table
                      AND c.relrowsecurity
                ) AND NOT EXISTS (
                    SELECT 1 FROM pg_policy p JOIN pg_class c ON c.oid = p.polrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'horizon_api' AND c.relname = read_table
                      AND p.polname = 'horizon_public_read'
                ) THEN
                    EXECUTE format(
                        'CREATE POLICY horizon_public_read ON horizon_api.%I FOR SELECT TO anon USING (true)',
                        read_table
                    );
                END IF;
            END IF;
        END LOOP;
    END IF;
END
$t72_public_reads$;
