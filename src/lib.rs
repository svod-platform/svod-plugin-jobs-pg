//! Postgres-backed job queue — an implementation of the `JobQueue` port.
//!
//! Why Postgres instead of Rabbit. The product already has a database, while a broker is another
//! service to deploy, monitor, and fix. At our volume (dozens of jobs per hour), polling a table
//! every few seconds costs less than operating a broker. Rabbit can become a second implementation
//! of this port when volume calls for it—the caller's code won't change.
//!
//! What is guaranteed: a job survives restarts, runs at least once, and is retried with an
//! increasing delay after failures. After [`MAX_ATTEMPTS`] attempts, it remains in the table with
//! the last error so a person can see it instead of it disappearing.
//!
//! What is NOT guaranteed: exactly-once execution. A worker can die between executing a job and
//! deleting its row, so the job will run again. The handler must tolerate this, as with any queue
//! that lacks a distributed transaction.
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Once, OnceLock};

use async_trait::async_trait;
use diesel::prelude::*;
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff::{SignedDuration, Timestamp};
use svod_kernel::error::{ApiResult, AppError};
use svod_kernel::events::EventBus;
use svod_kernel::jobs::{JobHandler, JobQueue, TrackedHandler, TrackedJobs};
use svod_kernel::platform::Port;
use svod_kernel::storage::PgPool;
use svod_kernel::storage::Storage;

mod dead_letters;
mod scheduler;
pub mod schema_sql;
mod tracked;
mod workers;
pub use scheduler::{SCHEDULE_MIGRATIONS, Schedule};
pub use workers::wait_idle;

/// Enabled when a database is available. Without `DATABASE_URL`, there is no queue: `enqueue` in
/// the core runs the job inline.
const DATABASE_URL: &str = "DATABASE_URL";

// Keep MAX_ATTEMPTS and both lease timeouts in sync with the indexed ready_at expression.
/// How many times to try before permanently deferring a job.
const MAX_ATTEMPTS: i32 = 5;

/// Remote producers rely on polling; local producers also wake workers after commit.
const POLL: std::time::Duration = std::time::Duration::from_millis(500);
const CAPACITY_RETRY_SECS: u32 = 5;

/// How long before a claimed job is considered abandoned (the worker died without releasing the
/// lock). Set this longer than the longest reasonable job, or a live job could be claimed twice.
const STUCK_MIN: i64 = 10;
const TRACKED_LEASE_SECS: i64 = 20;

const LEGACY_HEARTBEAT: std::time::Duration = std::time::Duration::from_secs(30);

diesel::table! {
    jobs (id) {
        id -> Uuid,
        kind -> Text,
        payload -> Bytea,
        attempts -> Integer,
        run_at -> Timestamptz,
        locked_at -> Nullable<Timestamptz>,
        last_error -> Nullable<Text>,
        created_at -> Timestamptz,
        owner -> Nullable<Text>,
    }
}

#[derive(QueryableByName)]
struct JobRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: uuid::Uuid,
    #[diesel(sql_type = diesel::sql_types::Text)]
    kind: String,
    #[diesel(sql_type = diesel::sql_types::Binary)]
    payload: Vec<u8>,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    attempts: i32,
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    locked_at: Timestamp,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    owner: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    state: Option<String>,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    progress: i64,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    max_attempts: i32,
}

#[derive(Queryable, Selectable, Debug)]
#[diesel(table_name = jobs)]
pub struct JobStatus {
    pub id: uuid::Uuid,
    pub kind: String,
    pub attempts: i32,
    pub run_at: Timestamp,
    pub locked_at: Option<Timestamp>,
    pub last_error: Option<String>,
    pub created_at: Timestamp,
}

/// Delay before the next attempt: 1, 2, 4, 8… minutes.
///
/// The delay increases instead of staying constant: frequent retries can overwhelm an unavailable
/// external service and flood the log. The first delay is short because most failures are transient
/// (for example, a brief network outage).
fn backoff_min(attempts: i32) -> i64 {
    1 << attempts.clamp(0, 6)
}

fn jitter(seconds: i64) -> i64 {
    if seconds <= 0 {
        return seconds;
    }
    let window = (seconds / 4).max(1) as u128;
    // Keep an upstream Retry-After as a lower bound while spacing replica retries.
    seconds + (uuid::Uuid::new_v4().as_u128() % (window + 1)) as i64
}

fn internal<E: std::fmt::Display>(e: E) -> AppError {
    AppError::Internal(format!("queue: {e}"))
}

pub struct PgJobQueue {
    pool: PgPool,
    handlers: Mutex<HashMap<&'static str, JobHandler>>,
    tracked_handlers: Mutex<HashMap<&'static str, TrackedHandler>>,
    events: OnceLock<Arc<dyn EventBus>>,
    turns: AtomicUsize,
    wakeup: tokio::sync::Notify,
    started: Once,
    config: workers::Config,
}

svod_kernel::port!(PgJobQueue, "PgJobQueue");

#[async_trait]
impl JobQueue for PgJobQueue {
    async fn enqueue(&self, kind: &str, payload: Vec<u8>) -> ApiResult<()> {
        let mut conn = self.pool.get().await.map_err(internal)?;
        Self::insert(&mut conn, kind, payload)
            .await
            .map_err(internal)?;
        self.wake_after_commit();
        Ok(())
    }

    async fn enqueue_in_transaction(
        &self,
        conn: &mut AsyncPgConnection,
        kind: &str,
        payload: Vec<u8>,
    ) -> ApiResult<()> {
        Self::insert(conn, kind, payload)
            .await
            .map_err(|_| AppError::Internal("Failed to insert a transactional job".into()))
    }

    fn wake_after_commit(&self) {
        self.wakeup.notify_waiters();
    }

    fn register(&self, kind: &'static str, handler: JobHandler) {
        if let Ok(mut g) = self.handlers.lock() {
            g.insert(kind, handler);
        }
    }
}

impl PgJobQueue {
    async fn insert(
        conn: &mut AsyncPgConnection,
        kind: &str,
        payload: Vec<u8>,
    ) -> diesel::QueryResult<()> {
        diesel::insert_into(jobs::table)
            .values((
                jobs::id.eq(uuid::Uuid::new_v4()),
                jobs::kind.eq(kind),
                jobs::payload.eq(payload),
            ))
            .execute(conn)
            .await?;
        Ok(())
    }

    pub async fn failed(&self, limit: u16) -> ApiResult<Vec<JobStatus>> {
        self.failed_before(limit, None).await
    }

    async fn failed_before(
        &self,
        limit: u16,
        cursor: Option<(Timestamp, uuid::Uuid)>,
    ) -> ApiResult<Vec<JobStatus>> {
        let mut db = self.pool.get().await.map_err(internal)?;
        let mut query = jobs::table
            .filter(jobs::owner.is_null())
            .filter(jobs::locked_at.is_null())
            .filter(jobs::attempts.ge(MAX_ATTEMPTS))
            .into_boxed();
        if let Some((at, id)) = cursor {
            query = query.filter(
                jobs::run_at
                    .lt(at)
                    .or(jobs::run_at.eq(at).and(jobs::id.gt(id))),
            );
        }
        query
            .order((jobs::run_at.desc(), jobs::id.asc()))
            .limit(i64::from(limit))
            .select(JobStatus::as_select())
            .load(&mut *db)
            .await
            .map_err(internal)
    }

    pub async fn retry(&self, id: uuid::Uuid) -> ApiResult<bool> {
        self.retry_after_attempts(id, 1).await
    }

    async fn retry_failed(&self, id: uuid::Uuid) -> ApiResult<bool> {
        self.retry_after_attempts(id, MAX_ATTEMPTS).await
    }

    async fn retry_after_attempts(&self, id: uuid::Uuid, minimum: i32) -> ApiResult<bool> {
        let mut db = self.pool.get().await.map_err(internal)?;
        let changed = diesel::update(
            jobs::table
                .find(id)
                .filter(jobs::owner.is_null())
                .filter(jobs::locked_at.is_null())
                .filter(jobs::attempts.ge(minimum)),
        )
        .set((
            jobs::attempts.eq(0),
            jobs::run_at.eq(Timestamp::now()),
            jobs::last_error.eq(None::<String>),
        ))
        .execute(&mut *db)
        .await
        .map_err(internal)?;
        if changed != 0 {
            self.wake_after_commit();
        }
        Ok(changed != 0)
    }

    pub async fn cancel(&self, id: uuid::Uuid) -> ApiResult<bool> {
        let mut db = self.pool.get().await.map_err(internal)?;
        diesel::delete(
            jobs::table
                .find(id)
                .filter(jobs::owner.is_null())
                .filter(jobs::locked_at.is_null()),
        )
        .execute(&mut *db)
        .await
        .map(|count| count != 0)
        .map_err(internal)
    }

    async fn discard_failed(&self, id: uuid::Uuid) -> ApiResult<bool> {
        let mut db = self.pool.get().await.map_err(internal)?;
        diesel::delete(
            jobs::table
                .find(id)
                .filter(jobs::owner.is_null())
                .filter(jobs::locked_at.is_null())
                .filter(jobs::attempts.ge(MAX_ATTEMPTS)),
        )
        .execute(&mut *db)
        .await
        .map(|count| count != 0)
        .map_err(internal)
    }

    /// Claim one job: an available job whose scheduled time has arrived, or an abandoned job.
    ///
    /// `FOR UPDATE SKIP LOCKED` ensures that two workers don't claim the same job or wait for each
    /// other.
    async fn take_class(
        &self,
        conn: &mut AsyncPgConnection,
        reserved: Option<i16>,
    ) -> ApiResult<Option<JobRow>> {
        let prefer = reserved.unwrap_or_else(|| {
            workers::TURNS[self.turns.fetch_add(1, Ordering::Relaxed) % workers::TURNS.len()]
        });
        diesel::sql_query(
            "WITH preferred AS MATERIALIZED (
                SELECT id FROM jobs
                WHERE execution_class = $2 AND ready_at <= now() AT TIME ZONE 'UTC'
                ORDER BY ready_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
             ), fallback AS (
                SELECT id FROM jobs
                WHERE NOT $3 AND NOT EXISTS (SELECT 1 FROM preferred)
                  AND ready_at <= now() AT TIME ZONE 'UTC'
                ORDER BY ready_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
             ), ready AS (
                SELECT id FROM preferred UNION ALL SELECT id FROM fallback
             )
             UPDATE jobs j SET
               locked_at = CASE
                 WHEN j.expires_at <= now() OR (j.state = 'running' AND j.attempts + 1 >= j.max_attempts)
                   OR (j.state IS NULL AND j.locked_at IS NOT NULL AND j.attempts + 1 >= $1)
                   THEN NULL ELSE now()
               END,
               attempts = j.attempts + CASE
                 WHEN j.locked_at IS NOT NULL AND (j.state IS NULL OR (j.state = 'running' AND j.expires_at > now()))
                   THEN 1 ELSE 0 END,
               state = CASE
                 WHEN j.owner IS NULL THEN NULL
                 WHEN j.expires_at <= now() OR (j.state = 'running' AND j.attempts + 1 >= j.max_attempts)
                   THEN 'failed'
                 ELSE 'running'
               END,
               last_error = CASE
                 WHEN j.expires_at <= now() THEN 'Job expired'
                 WHEN j.locked_at IS NOT NULL THEN 'Worker lease expired'
                 ELSE j.last_error
               END
             FROM ready WHERE j.id = ready.id
             RETURNING j.id, j.kind, j.payload, j.attempts, COALESCE(j.locked_at, now()) AS locked_at, j.owner,
                       j.state, j.progress, j.max_attempts",
        )
        .bind::<diesel::sql_types::Integer, _>(MAX_ATTEMPTS)
        .bind::<diesel::sql_types::SmallInt, _>(prefer)
        .bind::<diesel::sql_types::Bool, _>(reserved.is_some())
        .get_result(conn)
        .await
        .optional()
        .map_err(internal)
    }

    #[cfg(test)]
    async fn take(&self, conn: &mut AsyncPgConnection) -> ApiResult<Option<JobRow>> {
        self.take_class(conn, None).await
    }

    #[cfg(test)]
    async fn run_once(&self) -> ApiResult<bool> {
        self.run_class(None).await
    }

    async fn run_class(&self, reserved: Option<i16>) -> ApiResult<bool> {
        let mut conn = self.pool.get().await.map_err(internal)?;
        if svod_kernel::runtime::draining() {
            return Ok(false);
        }
        let Some(mut job) = self.take_class(&mut conn, reserved).await? else {
            return Ok(false);
        };
        if let Some(owner) = job.owner.take() {
            drop(conn);
            return self.run_tracked(job, owner).await.map(|()| true);
        }
        if job.attempts >= MAX_ATTEMPTS {
            tracing::warn!(job = %job.id, kind = %job.kind, "Abandoned job moved to dead letters");
            return Ok(true);
        }
        let handler = self
            .handlers
            .lock()
            .ok()
            .and_then(|g| g.get(job.kind.as_str()).cloned());
        let Some(handler) = handler else {
            // If there is no handler, don't spin pointlessly: defer the job and record the reason.
            // This can happen during deployment when a job was queued by a newer version.
            tracing::warn!("queue: no handler for “{}”", job.kind);
            self.fail(&mut conn, &job, "no handler").await?;
            return Ok(true);
        };
        // The handler may need the only connection in a small pool.
        drop(conn);
        let started = std::time::Instant::now();
        let mut work = handler(std::mem::take(&mut job.payload));
        let result = loop {
            tokio::select! {
                result = &mut work => break result,
                _ = tokio::time::sleep(LEGACY_HEARTBEAT) => {
                    match self.renew_legacy(&mut job).await {
                        Ok(true) => (),
                        other => {
                            svod_kernel::telemetry::observe("job", &job.kind, started.elapsed(), false);
                            return other.map(|_| true);
                        }
                    }
                }
            }
        };
        svod_kernel::telemetry::observe("job", &job.kind, started.elapsed(), result.is_ok());
        let mut conn = self.pool.get().await.map_err(internal)?;
        match result {
            Ok(()) => {
                diesel::delete(
                    jobs::table
                        .find(job.id)
                        .filter(jobs::locked_at.eq(job.locked_at)),
                )
                .execute(&mut *conn)
                .await
                .map_err(internal)?;
            }
            Err(e) => {
                self.fail(&mut conn, &job, &e.to_string()).await?;
            }
        }
        Ok(true)
    }

    async fn renew_legacy(&self, job: &mut JobRow) -> ApiResult<bool> {
        use diesel::sql_types::{BigInt, Timestamptz, Uuid};

        #[derive(QueryableByName)]
        struct Lease {
            #[diesel(sql_type = Timestamptz)]
            locked_at: Timestamp,
        }

        let mut conn = self.pool.get().await.map_err(internal)?;
        let lease = diesel::sql_query(
            "UPDATE jobs SET locked_at = now()
             WHERE id = $1 AND locked_at = $2 AND locked_at > now() - $3 * interval '1 minute'
             RETURNING locked_at",
        )
        .bind::<Uuid, _>(job.id)
        .bind::<Timestamptz, _>(job.locked_at)
        .bind::<BigInt, _>(STUCK_MIN)
        .get_result::<Lease>(&mut *conn)
        .await
        .optional()
        .map_err(internal)?;
        if let Some(lease) = lease {
            job.locked_at = lease.locked_at;
            return Ok(true);
        }
        Ok(false)
    }

    async fn fail(&self, conn: &mut AsyncPgConnection, job: &JobRow, err: &str) -> ApiResult<()> {
        let attempts = job.attempts + 1;
        let next = Timestamp::now() + SignedDuration::from_secs(jitter(backoff_min(attempts) * 60));
        if attempts >= MAX_ATTEMPTS {
            tracing::error!(
                "queue: “{}” failed after {attempts} attempts, leaving in table: {err}",
                job.kind
            );
        }
        diesel::update(
            jobs::table
                .find(job.id)
                .filter(jobs::locked_at.eq(job.locked_at)),
        )
        .set((
            jobs::attempts.eq(attempts),
            jobs::run_at.eq(next),
            jobs::locked_at.eq(None::<Timestamp>),
            jobs::last_error.eq(err),
        ))
        .execute(conn)
        .await
        .map_err(internal)?;
        Ok(())
    }
}

pub struct JobsPgPlugin;

#[async_trait]
impl svod_kernel::plugin::Plugin for JobsPgPlugin {
    fn manifest(&self) -> svod_kernel::plugin::PluginManifest {
        svod_kernel::plugin::PluginManifest {
            id: "jobs-pg",
            version: env!("CARGO_PKG_VERSION"),
            kernel: "0.4",
            name: "Job queue (Postgres)",
            deps: &[],
            default_enabled: true,
            requires: &[Storage::NAME],
            // Declare this under exactly the same condition used below to register it. Without
            // this, the application wouldn't start without a database: the platform saw the
            // promised port, couldn't find it in the registry, and refused to build the
            // application. The neighboring plugins (files, files-s3, cache-redis) follow the same
            // pattern; this plugin was the exception.
            provides: if svod_kernel::config::str_var(DATABASE_URL).is_some() {
                &[
                    <dyn JobQueue as Port>::NAME,
                    <dyn TrackedJobs as Port>::NAME,
                    PgJobQueue::NAME,
                ]
            } else {
                &[]
            },
            features: &["jobs"],
        }
    }

    fn migrations(&self) -> &'static [svod_kernel::migrations::Migration] {
        schema_sql::MIGRATIONS
    }

    fn routes(&self) -> axum::Router<svod_kernel::AppState> {
        dead_letters::routes()
    }

    fn openapi(&self) -> Option<utoipa::openapi::OpenApi> {
        use utoipa::OpenApi;
        Some(dead_letters::Doc::openapi())
    }

    async fn provide_ports(
        &self,
        platform: &mut svod_kernel::platform::Platform,
    ) -> anyhow::Result<()> {
        let storage = platform.require::<Storage>();
        let Some(pool) = storage.pool() else {
            // Without a database (demo mode), there is no queue: callers run jobs themselves.
            return Ok(());
        };
        let q = Arc::new(PgJobQueue {
            pool: pool.clone(),
            handlers: Mutex::new(HashMap::new()),
            tracked_handlers: Mutex::new(HashMap::new()),
            events: OnceLock::new(),
            turns: AtomicUsize::new(1),
            wakeup: tokio::sync::Notify::new(),
            started: Once::new(),
            config: workers::Config::read()?,
        });
        platform.provide_named::<dyn svod_kernel::diagnostics::Probe>("jobs-pg", q.clone())?;
        platform
            .provide(q.clone())
            .provide::<dyn JobQueue>(q.clone())
            .provide::<dyn TrackedJobs>(q);
        Ok(())
    }

    fn wire(&self, state: &svod_kernel::AppState) {
        if let (Some(queue), Some(bus)) = (state.get::<PgJobQueue>(), state.get::<dyn EventBus>()) {
            let _ = queue.events.set(bus);
        }
    }

    fn configure(
        &self,
        state: &svod_kernel::AppState,
        _: &svod_kernel::domain::settings::Settings,
    ) {
        let Some(queue) = state.get::<PgJobQueue>() else {
            return;
        };
        // configure runs after all handlers have been wired and runs again when settings change.
        queue.started.call_once(|| workers::start(state, &queue));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The delay increases rather than staying constant: frequent retries can overwhelm an
    /// unavailable service and flood the log. It must not increase indefinitely—there must be a
    /// cap.
    #[test]
    fn retry_backoff_grows_until_capped() {
        assert_eq!(backoff_min(1), 2);
        assert_eq!(backoff_min(2), 4);
        assert!(backoff_min(3) < backoff_min(4), "should grow");
        assert_eq!(backoff_min(50), backoff_min(6), "ceiling holds");
    }

    /// The first attempt shouldn't wait long: most failures are transient.
    #[test]
    fn first_retry_has_short_delay() {
        assert!(backoff_min(0) <= 1);
    }

    /// The port declaration must match what the plugin actually registers. If they differ, the
    /// application won't start at all; the queue won't simply be lost. The platform checks this at
    /// startup.
    ///
    /// The test keeps the environment variable scoped to itself. It runs in isolation
    /// (`--test-threads=1` is not needed; both branches are checked sequentially).
    #[test]
    fn declared_port_matches_registration_condition() {
        use svod_kernel::plugin::Plugin;
        let original = std::env::var(DATABASE_URL).ok();

        unsafe { std::env::remove_var(DATABASE_URL) };
        assert!(
            JobsPgPlugin.manifest().provides.is_empty(),
            "without a database, the port is not registered, so it cannot be promised"
        );

        unsafe { std::env::set_var(DATABASE_URL, "postgres://localhost/x") };
        assert_eq!(
            JobsPgPlugin.manifest().provides,
            &[
                <dyn JobQueue as Port>::NAME,
                <dyn TrackedJobs as Port>::NAME,
                PgJobQueue::NAME
            ],
            "with a database, the queue exists and must be declared"
        );

        match original {
            Some(v) => unsafe { std::env::set_var(DATABASE_URL, v) },
            None => unsafe { std::env::remove_var(DATABASE_URL) },
        }
    }
}
