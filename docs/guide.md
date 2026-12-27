# Queue integration and operations

## Deployment

The queue shares the host's PostgreSQL pool and depends on the kernel's `Storage` port. The plugin migrations own the `jobs`, `job_result_pages` and `job_submission_receipts` tables. Apply them using the host migration lifecycle before serving work; do not manually copy tables or edit the lease/index expressions. The scheduling plugin owns the `job_schedules` migration.

Configure `DATABASE_URL` and size the host's `DB_POOL_MAX_SIZE` against the number of application replicas, active workers and database limits.

| Variable | Default | Behavior |
| --- | --- | --- |
| `SVOD_JOB_WORKERS_MIN` | 5 | Minimum active worker count. |
| `SVOD_JOB_WORKERS_MAX` | 16 | Maximum active worker count. |
| `SVOD_JOB_WORKERS_RESERVED` | `interactive,dashboard,workflow` | One dedicated worker per listed class; set `none` for no reservations. |
| `SVOD_JOB_RESULT_RETENTION_SECS` | 604800 | Retain completed result pages for seven days; zero disables cleanup, maximum one year. |
| `SVOD_MODE` | `all` | Kernel runtime mode; `all` and `worker` execute jobs, `all` and `scheduler` perform scheduled work and completed-page cleanup, `api` does neither. |

Reservation count must be less than the minimum worker count; minimum must be no greater than maximum; maximum is 128. Unknown class names or invalid numbers are rejected. Shared workers rotate priorities and can fall back to another available lane. Reserved workers take only their configured lane. Worker scaling samples queue pressure every two seconds, increasing on sustained demand and reducing after several quiet samples. Workers poll every half second when idle; local producers can wake them on committed work.

The execution classes (derived from job kind and the interactive flag) are `system`, `interactive`, `dashboard`, `integration`, `import`, `workflow`, `history`, and `export`. Prefixes such as `dashboard.`, `import.`, `workflow.`, `history.` and `export.` choose the corresponding lane, as do the equivalent `plugin-host.` prefixes. `graphql.report` uses export, `interactive.` or the interactive flag chooses interactive unless a higher-priority explicit category matched, `integration.` and remaining `plugin-host.` use integration, and other kinds use system. These are execution lanes, not security boundaries.

## Ordinary jobs

Register a handler in the consumer plugin's `wire` hook, before Jobs PG starts workers during `configure`:

```rust
use std::sync::Arc;
use svod_kernel::{AppState, jobs::JobQueue, error::{ApiResult, AppError}};

fn wire(state: &AppState) {
    if let Some(queue) = state.get::<dyn JobQueue>() {
        queue.register("reports.refresh", Arc::new(|payload| Box::pin(async move {
            let _report_id = String::from_utf8(payload)?;
            // Refresh the report using an idempotent operation.
            Ok(())
        })));
    }
}

async fn enqueue_report(state: &AppState, id: &str) -> ApiResult<()> {
    let queue = state.get::<dyn JobQueue>()
        .ok_or_else(|| AppError::NotConfigured("Job queue unavailable".into()))?;
    queue.enqueue("reports.refresh", id.as_bytes().to_vec()).await
}
```

Use the same kind for registration and submission across worker replicas. The ordinary handler receives payload bytes, not a job ID; include an application-level idempotency identifier in the payload. Enqueue success means accepted for execution, not completed.

For work that must be atomically coupled to domain writes, call `JobQueue::enqueue_in_transaction(&mut conn, kind, payload)` inside an open PostgreSQL transaction. Call `wake_after_commit()` only after a successful commit. Ordinary `enqueue` performs the wake itself. Alternatively the kernel's `jobs::enqueue` helper deliberately falls back to inline execution if the queue is absent or rejects the submission; use that helper only when this behavior is appropriate.

Ordinary jobs deliver at least once, not exactly once. Workers claim available rows using PostgreSQL `FOR UPDATE SKIP LOCKED`, renew leases every 30 seconds, and reclaim abandoned jobs after 10 minutes. A failure increments attempts, applies increasing delayed backoff with jitter (first recorded failure: two minutes plus jitter), and retains the final error after five attempts. A missing handler is also retried. Success removes the row. Plan external side effects to tolerate retries and uncertain network outcomes.

## Tracked jobs

Use `TrackedJobs` for work with owner-visible state and results:

```rust
use std::sync::Arc;
use svod_kernel::{jobs::{TrackedJobs, JobOutcome, JobPolicy, Submission}, error::ApiResult};

fn register(queue: &dyn TrackedJobs) {
    queue.register_tracked("export.example", Arc::new(|run| Box::pin(async move {
        JobOutcome::Complete(serde_json::json!({"bytes": run.payload.len()}))
    })));
}

async fn submit(queue: &dyn TrackedJobs, authenticated_uid: String) -> ApiResult<uuid::Uuid> {
    queue.submit(Submission {
        kind: "export.example",
        owner: authenticated_uid,
        connection: "example".into(),
        payload: vec![1, 2, 3],
        interactive: false,
        policy: JobPolicy { capacity: 16, max_attempts: 4, timeout_secs: 300 },
    }).await
}
```

The owner is an immutable authenticated UID; check the user's access to the underlying data before submit, retry, input or result access. The port scopes queries to the supplied owner, but it does not authenticate caller input. Capacity counts queued and running tracked jobs for the connection across replicas; exhaustion returns a retry delay. The deadline covers waiting, retries and execution, rather than only the handler. Use `submit_once` with a key (1–256 bytes, no control characters) and a stable request fingerprint to deduplicate submissions for the same kind and owner. Reusing the key with a different fingerprint returns a conflict.

Available states are `queued`, `running`, `completed`, `failed` and `cancelled`. A tracked handler receives a stable job ID, owner, payload, failure count and progress:

| Outcome | Effect |
| --- | --- |
| `Complete(value)` | Store the JSON summary and complete. |
| `Page { payload, progress, rows }` | Store a JSON array at the current page; atomically update checkpoint bytes and increment progress by exactly one. |
| `Retry { delay_secs, error }` | Charge a failed attempt and retry with delay/jitter until the policy limit. |
| `Defer(seconds)` | Delay without charging an attempt or changing the checkpoint. |
| `Fail(error)` | Terminal failure, recording the error. |

Every five seconds a tracked worker renews its claim; another worker may reclaim after 20 seconds without renewal. A page may be recomputed, so key external side effects by job ID and page number. `tracked` reads the current state; `tracked_input` reads original input; `page` returns a saved page. `cancel_tracked` marks active work cancelled and clears the claim, but does not undo external side effects already performed. `retry_tracked` accepts failed or cancelled jobs, applies the supplied current policy, restores original input and removes old pages. Cleanup removes expired pages from completed jobs, not all job metadata or failed-job data. Define a product-specific retention and access policy for sensitive payloads/results.

If an `EventBus` is present, state changes produce `jobs.changed` hints addressed to the owner UID; use `tracked` as the source of truth rather than assuming delivery is reliable.

## Administrator dead letters

These routes are mounted at the host's usual `/api/v1` prefix. All require a current authenticated user with the kernel `ADMIN` capability; the string role name alone is not sufficient.

| Method and path | Purpose |
| --- | --- |
| `GET /api/v1/jobs/dead-letters` | List failed ordinary unclaimed jobs; `limit` defaults to 50 (1–200). |
| `POST /api/v1/jobs/dead-letters/{id}/retry` | Retry a failed ordinary job. |
| `DELETE /api/v1/jobs/dead-letters/{id}` | Permanently discard a failed ordinary job. |

For the next listing page, supply both `before_at` (timestamp) and `before_id` (UUID) from the last row's `run_at` and `id`. Successful retry/discard is HTTP 204; absent or ineligible rows return 404. An unavailable queue returns 503. The internal `PgJobQueue` also exposes `failed(limit)`, `retry(id)` for previously attempted jobs and `cancel(id)` for unclaimed ordinary jobs; enforce access in all product wrappers. Do not include secrets in errors or payload logging.

## Operations

The named `jobs-pg` probe exposes ready, running, delayed, retrying, oldest ready age and dead-letter counts per execution lane. Dead letters mark that lane degraded. Use [svod-plugin-observability](https://github.com/svod-platform/svod-plugin-observability) for administrator diagnostics. Enable scheduling/cleanup in at least one applicable process if result-page retention is desired. After initiating kernel drain, `wait_idle()` waits for local claims, handlers, schedules and maintenance to finish; it is not a cluster-wide drain.

## Tests

Run `cargo test --all` for unit tests. The ignored tests require an isolated PostgreSQL database with permission to create schemas:

```sh
unset TEST_DATABASE_URL # The tracked-job tests prefer this variable when set.
SVOD_TEST_DATABASE_URL=postgres://localhost/svod_test cargo test -- --ignored
```

The PostgreSQL tests exercise durable job claims, scheduling, retries and tracked-state behavior. Use a disposable database (the tests create and remove test schemas), never a production instance.

Source: [queue](../src/lib.rs), [tracked jobs](../src/tracked.rs), [workers](../src/workers.rs), [migrations](../src/schema_sql.rs), [dead-letter API](../src/dead_letters.rs).
