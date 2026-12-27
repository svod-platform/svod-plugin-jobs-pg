//! Queue table. Like all other tables, it belongs to the plugin; the core schema doesn't know about
//! it.
use svod_kernel::migrations::Migration;

pub const MIGRATIONS: &[Migration] = &[
    Migration::baseline(
        "2026-08-25-000000_jobs",
        "jobs",
        "CREATE TABLE jobs (
    id uuid NOT NULL,
    kind text NOT NULL,
    payload bytea NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    -- When to retry. A retry moves this time forward instead of sleeping in the process: a restart
    -- must not reset the delay.
    run_at timestamp with time zone DEFAULT now() NOT NULL,
    -- Who claimed the job and when. Empty means available. A job claimed by a worker that died is
    -- released after the timeout (see STUCK in lib.rs).
    locked_at timestamp with time zone,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT jobs_pkey PRIMARY KEY (id)
);
-- The query is always the same: available jobs whose scheduled time has arrived, ordered by age.
CREATE INDEX idx_jobs_ready ON jobs USING btree (run_at) WHERE locked_at IS NULL;",
    ),
    Migration::new(
        "2026-12-26-000000_tracked_jobs",
        "ALTER TABLE jobs
       ADD COLUMN owner text,
       ADD COLUMN connection text,
       ADD COLUMN state text,
       ADD COLUMN initial_payload bytea,
       ADD COLUMN interactive boolean NOT NULL DEFAULT false,
       ADD COLUMN max_attempts integer NOT NULL DEFAULT 5,
       ADD COLUMN progress bigint NOT NULL DEFAULT 0,
       ADD COLUMN result jsonb,
       ADD COLUMN expires_at timestamptz;
     CREATE INDEX idx_jobs_active_run ON jobs (run_at)
       WHERE state IS NULL OR state IN ('queued', 'running');
     CREATE INDEX idx_jobs_active_connection ON jobs (connection)
       WHERE state IN ('queued', 'running');
     CREATE TABLE job_result_pages (
       job_id uuid NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
       page bigint NOT NULL,
       rows jsonb NOT NULL,
       PRIMARY KEY (job_id, page)
     );",
    ),
    Migration::new(
        "2026-12-26-000001_job_execution_classes",
        "ALTER TABLE jobs
          ADD COLUMN execution_class smallint GENERATED ALWAYS AS (
            CASE
              WHEN kind LIKE 'dashboard.%' OR kind LIKE 'plugin-host.dashboard.%' THEN 2
              WHEN kind LIKE 'import.%' OR kind LIKE 'plugin-host.import.%' THEN 4
              WHEN kind LIKE 'workflow.%' OR kind LIKE 'plugin-host.workflow.%' THEN 5
              WHEN kind LIKE 'history.%' OR kind LIKE 'plugin-host.history.%' THEN 6
              WHEN kind LIKE 'export.%' OR kind LIKE 'plugin-host.export.%' OR kind = 'graphql.report' THEN 7
              WHEN interactive OR kind LIKE 'interactive.%' THEN 1
              WHEN kind LIKE 'integration.%' OR kind LIKE 'plugin-host.%' THEN 3
              ELSE 0
            END
          ) STORED,
          ADD COLUMN ready_at timestamp GENERATED ALWAYS AS (
            CASE
              WHEN state IS NULL AND attempts < 5 THEN
                GREATEST(run_at AT TIME ZONE 'UTC', (locked_at AT TIME ZONE 'UTC') + interval '10 minutes')
              WHEN state = 'queued' THEN LEAST(run_at, expires_at) AT TIME ZONE 'UTC'
              WHEN state = 'running' THEN
                LEAST(expires_at AT TIME ZONE 'UTC', (locked_at AT TIME ZONE 'UTC') + interval '20 seconds')
            END
          ) STORED,
          ADD COLUMN pages_completed_at timestamptz;
        UPDATE jobs SET pages_completed_at = run_at WHERE state = 'completed' AND progress > 0;
        CREATE INDEX idx_jobs_class_due ON jobs (execution_class, ready_at, id) WHERE ready_at IS NOT NULL;
        CREATE INDEX idx_jobs_due ON jobs (ready_at, id) WHERE ready_at IS NOT NULL;
        CREATE INDEX idx_jobs_completed_pages ON jobs (pages_completed_at, id)
          WHERE pages_completed_at IS NOT NULL;
        CREATE INDEX idx_jobs_dead_letters ON jobs (run_at DESC, id)
          WHERE owner IS NULL AND attempts >= 5 AND locked_at IS NULL;",
    ),
    Migration::new(
        "2026-12-27-000000_job_submission_receipts",
        "CREATE TABLE job_submission_receipts (
           kind text NOT NULL,
           owner text NOT NULL,
           key text NOT NULL,
           fingerprint text NOT NULL,
           job_id uuid NOT NULL UNIQUE REFERENCES jobs (id) ON DELETE CASCADE,
           PRIMARY KEY (kind, owner, key)
         );",
    ),
];
