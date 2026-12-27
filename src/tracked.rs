use std::time::Duration;

use diesel::sql_types::{
    BigInt, Binary, Bool, Integer, Jsonb, Nullable, Text, Timestamptz, Uuid as SqlUuid,
};
use diesel_async::AsyncConnection;
use serde_json::{Value, json};
use svod_kernel::{
    events::Event,
    jobs::{JobOutcome, JobPolicy, Submission, TRACKED_JOB_CHANGED, TrackedRun, TrackedStatus},
};
use uuid::Uuid;

use super::*;

const HEARTBEAT: Duration = Duration::from_secs(5);

fn attempts(policy: JobPolicy) -> ApiResult<i32> {
    i32::try_from(policy.max_attempts)
        .ok()
        .filter(|&n| n > 0 && policy.timeout_secs > 0)
        .ok_or_else(|| AppError::BadRequest("Invalid job attempts or deadline".into()))
}

#[derive(QueryableByName)]
struct StatusRow {
    #[diesel(sql_type = SqlUuid)]
    id: Uuid,
    #[diesel(sql_type = Text)]
    owner: String,
    #[diesel(sql_type = Text)]
    connection: String,
    #[diesel(sql_type = Text)]
    state: String,
    #[diesel(sql_type = Integer)]
    attempts: i32,
    #[diesel(sql_type = BigInt)]
    progress: i64,
    #[diesel(sql_type = Nullable<Jsonb>)]
    result: Option<Value>,
    #[diesel(sql_type = Nullable<Text>)]
    last_error: Option<String>,
}

impl From<StatusRow> for TrackedStatus {
    fn from(row: StatusRow) -> Self {
        Self {
            id: row.id,
            owner: row.owner,
            connection: row.connection,
            state: row.state,
            attempts: row.attempts,
            progress: row.progress as u64,
            result: row.result,
            error: row.last_error,
        }
    }
}

#[derive(QueryableByName)]
struct Transition {
    #[diesel(sql_type = Text)]
    state: String,
    #[diesel(sql_type = Integer)]
    attempts: i32,
    #[diesel(sql_type = BigInt)]
    progress: i64,
}

#[derive(QueryableByName)]
struct Input {
    #[diesel(sql_type = Binary)]
    initial_payload: Vec<u8>,
}

#[derive(QueryableByName)]
struct Page {
    #[diesel(sql_type = Jsonb)]
    rows: Value,
}

#[derive(QueryableByName)]
struct Lease {
    #[diesel(sql_type = Timestamptz)]
    locked_at: Timestamp,
}

async fn has_capacity(
    db: &mut AsyncPgConnection,
    connection: &str,
    capacity: u32,
) -> diesel::QueryResult<bool> {
    #[derive(QueryableByName)]
    struct Room {
        #[diesel(sql_type = Bool)]
        available: bool,
    }

    // Separate statements let a waiter count inserts committed by the previous lock holder.
    diesel::sql_query("SELECT pg_advisory_xact_lock(hashtextextended($1, 770105241))")
        .bind::<Text, _>(connection)
        .execute(db)
        .await?;
    diesel::sql_query(
        "SELECT count(*) < $2 AS available FROM jobs
         WHERE connection = $1 AND state IN ('queued', 'running')",
    )
    .bind::<Text, _>(connection)
    .bind::<BigInt, _>(i64::from(capacity))
    .get_result::<Room>(db)
    .await
    .map(|room| room.available)
}

fn owner_required(owner: &str) -> ApiResult<()> {
    if owner.is_empty() {
        return Err(AppError::Unauthorized);
    }
    Ok(())
}

async fn owned_status(
    db: &mut AsyncPgConnection,
    id: Uuid,
    owner: &str,
) -> diesel::QueryResult<StatusRow> {
    diesel::sql_query(
        "SELECT id, owner, connection, state, attempts, progress, result, last_error
         FROM jobs WHERE id = $1 AND owner = $2",
    )
    .bind::<SqlUuid, _>(id)
    .bind::<Text, _>(owner)
    .get_result(db)
    .await
}

fn lookup(error: diesel::result::Error) -> AppError {
    match error {
        diesel::result::Error::NotFound => AppError::NotFound,
        error => internal(error),
    }
}

#[derive(QueryableByName)]
struct Receipt {
    #[diesel(sql_type = SqlUuid)]
    job_id: Uuid,
    #[diesel(sql_type = Text)]
    fingerprint: String,
}

async fn lock_receipt(
    db: &mut AsyncPgConnection,
    job: &Submission,
    key: &str,
) -> diesel::QueryResult<Option<Receipt>> {
    // The two-int advisory lock space is separate from the connection capacity locks.
    diesel::sql_query(
        "SELECT pg_advisory_xact_lock(770105242, hashtext(jsonb_build_array($1::text, $2::text, $3::text)::text))",
    )
    .bind::<Text, _>(job.kind)
    .bind::<Text, _>(&job.owner)
    .bind::<Text, _>(key)
    .execute(db)
    .await?;
    diesel::sql_query(
        "SELECT job_id, fingerprint FROM job_submission_receipts
         WHERE kind = $1 AND owner = $2 AND key = $3",
    )
    .bind::<Text, _>(job.kind)
    .bind::<Text, _>(&job.owner)
    .bind::<Text, _>(key)
    .get_result(db)
    .await
    .optional()
}

#[async_trait]
impl TrackedJobs for PgJobQueue {
    fn register_tracked(&self, kind: &'static str, handler: TrackedHandler) {
        if let Ok(mut handlers) = self.tracked_handlers.lock() {
            handlers.insert(kind, handler);
        }
    }
    async fn submit(&self, job: Submission) -> ApiResult<Uuid> {
        self.submit_tracked(job, None).await
    }
    async fn submit_once(&self, job: Submission, key: &str, fingerprint: &str) -> ApiResult<Uuid> {
        if key.is_empty() || key.len() > 256 || key.chars().any(|c| c.is_control()) {
            return Err(AppError::BadRequest("Invalid job idempotency key".into()));
        }
        self.submit_tracked(job, Some((key, fingerprint))).await
    }

    async fn tracked(&self, id: Uuid, owner: &str) -> ApiResult<TrackedStatus> {
        owner_required(owner)?;
        let mut db = self.pool.get().await.map_err(internal)?;
        owned_status(&mut db, id, owner)
            .await
            .map(Into::into)
            .map_err(lookup)
    }

    async fn tracked_input(&self, id: Uuid, owner: &str) -> ApiResult<Vec<u8>> {
        owner_required(owner)?;
        let mut db = self.pool.get().await.map_err(internal)?;
        diesel::sql_query("SELECT initial_payload FROM jobs WHERE id = $1 AND owner = $2")
            .bind::<SqlUuid, _>(id)
            .bind::<Text, _>(owner)
            .get_result::<Input>(&mut *db)
            .await
            .map(|row| row.initial_payload)
            .map_err(lookup)
    }

    async fn cancel_tracked(&self, id: Uuid, owner: &str) -> ApiResult<TrackedStatus> {
        owner_required(owner)?;
        let mut db = self.pool.get().await.map_err(internal)?;
        let changed = diesel::sql_query(
            "UPDATE jobs SET state = 'cancelled', locked_at = NULL, last_error = NULL
             WHERE id = $1 AND owner = $2 AND state IN ('queued', 'running')
             RETURNING id, owner, connection, state, attempts, progress, result, last_error",
        )
        .bind::<SqlUuid, _>(id)
        .bind::<Text, _>(owner)
        .get_result::<StatusRow>(&mut *db)
        .await
        .optional()
        .map_err(internal)?;
        if let Some(row) = changed {
            self.changed(id, owner, &row.state, row.attempts, row.progress as u64);
            return Ok(row.into());
        }
        owned_status(&mut db, id, owner)
            .await
            .map(Into::into)
            .map_err(lookup)
    }

    async fn retry_tracked(
        &self,
        id: Uuid,
        owner: &str,
        policy: JobPolicy,
    ) -> ApiResult<TrackedStatus> {
        owner_required(owner)?;
        let max_attempts = attempts(policy)?;
        let mut db = self.pool.get().await.map_err(internal)?;
        let row = db
            .transaction::<_, diesel::result::Error, _>(async |db| {
                let previous = owned_status(db, id, owner).await?;
                if !matches!(previous.state.as_str(), "failed" | "cancelled") {
                    return Ok(Err(AppError::Conflict(
                        "Only failed or cancelled jobs can be retried".into(),
                    )));
                }
                if !has_capacity(db, &previous.connection, policy.capacity).await? {
                    return Ok(Err(AppError::RateLimited(CAPACITY_RETRY_SECS)));
                }
                let row = diesel::sql_query(
                    "UPDATE jobs SET state = 'queued', payload = initial_payload, progress = 0,
                   attempts = 0, max_attempts = $4, run_at = now(), expires_at = now() + $3 * interval '1 second',
                   locked_at = NULL, result = NULL, last_error = NULL
                 WHERE id = $1 AND owner = $2 AND state IN ('failed', 'cancelled')
                 RETURNING id, owner, connection, state, attempts, progress, result, last_error",
                )
                .bind::<SqlUuid, _>(id)
                .bind::<Text, _>(owner)
                .bind::<BigInt, _>(i64::from(policy.timeout_secs))
                .bind::<Integer, _>(max_attempts)
                .get_result::<StatusRow>(db)
                .await
                .optional()?;
                let Some(row) = row else {
                    return Ok(Err(AppError::Conflict(
                        "Job has already been retried".into(),
                    )));
                };
                diesel::sql_query("DELETE FROM job_result_pages WHERE job_id = $1")
                    .bind::<SqlUuid, _>(id)
                    .execute(db)
                    .await?;
                Ok(Ok(row))
            })
            .await
            .map_err(lookup)??;
        self.changed(id, owner, &row.state, row.attempts, row.progress as u64);
        self.wake_after_commit();
        Ok(row.into())
    }

    async fn page(&self, id: Uuid, owner: &str, page: u64) -> ApiResult<Value> {
        owner_required(owner)?;
        let page = i64::try_from(page).map_err(|_| AppError::NotFound)?;
        let mut db = self.pool.get().await.map_err(internal)?;
        diesel::sql_query(
            "SELECT p.rows FROM job_result_pages p JOIN jobs j ON j.id = p.job_id
             WHERE p.job_id = $1 AND j.owner = $2 AND p.page = $3",
        )
        .bind::<SqlUuid, _>(id)
        .bind::<Text, _>(owner)
        .bind::<BigInt, _>(page)
        .get_result::<Page>(&mut *db)
        .await
        .map(|page| page.rows)
        .map_err(lookup)
    }
}

impl PgJobQueue {
    async fn submit_tracked(&self, job: Submission, once: Option<(&str, &str)>) -> ApiResult<Uuid> {
        owner_required(&job.owner)?;
        let max_attempts = attempts(job.policy)?;
        let mut db = self.pool.get().await.map_err(internal)?;
        let (id, inserted) = db.transaction::<_, diesel::result::Error, _>(async |db| {
            if let Some((key, fingerprint)) = once
                && let Some(receipt) = lock_receipt(db, &job, key).await?
            {
                return Ok(if receipt.fingerprint == fingerprint {
                    Ok((receipt.job_id, false))
                } else {
                    Err(AppError::Conflict("Job idempotency key reused with a different fingerprint".into()))
                });
            }
            if !has_capacity(db, &job.connection, job.policy.capacity).await? {
                return Ok(Err(AppError::RateLimited(CAPACITY_RETRY_SECS)));
            }
            let id = Uuid::new_v4();
            diesel::sql_query(
                "INSERT INTO jobs (id, kind, owner, connection, payload, initial_payload,
                                   state, interactive, max_attempts, expires_at)
                 VALUES ($1, $2, $3, $4, $5, $5, 'queued', $6, $7, now() + $8 * interval '1 second')",
            )
            .bind::<SqlUuid, _>(id)
            .bind::<Text, _>(job.kind)
            .bind::<Text, _>(&job.owner)
            .bind::<Text, _>(&job.connection)
            .bind::<Binary, _>(&job.payload)
            .bind::<Bool, _>(job.interactive)
            .bind::<Integer, _>(max_attempts)
            .bind::<BigInt, _>(i64::from(job.policy.timeout_secs))
            .execute(db)
            .await?;
            if let Some((key, fingerprint)) = once {
                diesel::sql_query(
                    "INSERT INTO job_submission_receipts (kind, owner, key, fingerprint, job_id)
                     VALUES ($1, $2, $3, $4, $5)",
                )
                .bind::<Text, _>(job.kind)
                .bind::<Text, _>(&job.owner)
                .bind::<Text, _>(key)
                .bind::<Text, _>(fingerprint)
                .bind::<SqlUuid, _>(id)
                .execute(db)
                .await?;
            }
            Ok(Ok((id, true)))
        }).await.map_err(internal)??;
        if inserted {
            self.changed(id, &job.owner, "queued", 0, 0);
            self.wake_after_commit();
        }
        Ok(id)
    }
    fn changed(&self, id: Uuid, owner: &str, state: &str, attempts: i32, progress: u64) {
        let Some(bus) = self.events.get() else { return };
        let mut event = Event::broadcast(
            TRACKED_JOB_CHANGED,
            Uuid::nil(),
            state.into(),
            json!({"attempts": attempts, "progress": progress}).to_string(),
            String::new(),
            Timestamp::now().to_string(),
        );
        event.anchor = Some(id);
        event.audience_users.push(owner.into());
        bus.publish(event);
    }

    pub(super) async fn run_tracked(&self, mut job: JobRow, owner: String) -> ApiResult<()> {
        let Some(state) = job.state.as_deref() else {
            return Err(internal("tracked job without state"));
        };
        self.changed(job.id, &owner, state, job.attempts, job.progress as u64);
        if state == "failed" {
            return Ok(());
        }
        let handler = self
            .tracked_handlers
            .lock()
            .ok()
            .and_then(|h| h.get(job.kind.as_str()).cloned());
        let started = std::time::Instant::now();
        let outcome = if let Some(handler) = handler {
            let mut work = handler(TrackedRun {
                id: job.id,
                owner: owner.clone(),
                payload: std::mem::take(&mut job.payload),
                attempts: job.attempts,
                progress: job.progress as u64,
            });
            loop {
                tokio::select! {
                    result = &mut work => break result,
                    _ = tokio::time::sleep(HEARTBEAT) => {
                        match self.renew(&mut job).await {
                            Ok(true) => (),
                            other => {
                                svod_kernel::telemetry::observe("job", &job.kind, started.elapsed(), false);
                                return other.map(|_| ());
                            }
                        }
                    }
                }
            }
        } else {
            JobOutcome::Retry {
                delay_secs: (backoff_min(job.attempts + 1) * 60) as u32,
                error: "No handler registered for this job".into(),
            }
        };
        let success = !matches!(outcome, JobOutcome::Retry { .. } | JobOutcome::Fail(_));
        svod_kernel::telemetry::observe("job", &job.kind, started.elapsed(), success);
        self.finish_tracked(&job, &owner, outcome).await
    }

    async fn renew(&self, job: &mut JobRow) -> ApiResult<bool> {
        let mut db = self.pool.get().await.map_err(internal)?;
        let lease = diesel::sql_query(
            "UPDATE jobs SET locked_at = now()
             WHERE id = $1 AND locked_at = $2 AND state = 'running' AND expires_at > now()
               AND locked_at > now() - $3 * interval '1 second'
             RETURNING locked_at",
        )
        .bind::<SqlUuid, _>(job.id)
        .bind::<Timestamptz, _>(job.locked_at)
        .bind::<BigInt, _>(TRACKED_LEASE_SECS)
        .get_result::<Lease>(&mut *db)
        .await
        .optional()
        .map_err(internal)?;
        if let Some(lease) = lease {
            job.locked_at = lease.locked_at;
            return Ok(true);
        }
        Ok(false)
    }

    async fn finish_tracked(
        &self,
        job: &JobRow,
        owner: &str,
        outcome: JobOutcome,
    ) -> ApiResult<()> {
        let mut attempts = job.attempts;
        let mut delay = 0;
        let mut payload = None;
        let mut progress = job.progress;
        let mut page = None;
        let mut result = None;
        let mut error = None;
        let state = match outcome {
            JobOutcome::Complete(summary) => {
                result = Some(summary);
                "completed"
            }
            JobOutcome::Page {
                payload: checkpoint,
                progress: next,
                rows,
            } if rows.is_array()
                && job
                    .progress
                    .checked_add(1)
                    .is_some_and(|expected| next == expected as u64) =>
            {
                payload = Some(checkpoint);
                progress = next as i64;
                page = Some(rows);
                "queued"
            }
            JobOutcome::Page { .. } => {
                attempts += 1;
                error = Some("Invalid job page or progress".into());
                "failed"
            }
            JobOutcome::Defer(seconds) => {
                delay = i64::from(seconds.max(1));
                "queued"
            }
            JobOutcome::Retry {
                delay_secs,
                error: detail,
            } => {
                attempts += 1;
                delay = jitter(i64::from(delay_secs));
                error = Some(detail);
                if attempts < job.max_attempts {
                    "queued"
                } else {
                    "failed"
                }
            }
            JobOutcome::Fail(detail) => {
                attempts += 1;
                error = Some(detail);
                "failed"
            }
        };
        let mut db = self.pool.get().await.map_err(internal)?;
        let change = db.transaction::<_, diesel::result::Error, _>(async |db| {
            let change = diesel::sql_query(
                "UPDATE jobs SET state = CASE WHEN expires_at <= now() THEN 'failed' ELSE $3 END,
                   locked_at = NULL, run_at = now() + $4 * interval '1 second', attempts = $5,
                   payload = CASE WHEN expires_at <= now() THEN payload ELSE COALESCE($6, payload) END,
                   progress = CASE WHEN expires_at <= now() THEN progress ELSE $7 END,
                   result = CASE WHEN expires_at <= now() THEN NULL ELSE $8 END,
                   pages_completed_at = CASE WHEN expires_at > now() AND $3 = 'completed' AND $7 > 0 THEN now() END,
                   last_error = CASE WHEN expires_at <= now() THEN 'Job expired' ELSE $9 END
                 WHERE id = $1 AND locked_at = $2 AND state = 'running'
                   AND locked_at > now() - $10 * interval '1 second'
                 RETURNING state, attempts, progress",
            )
            .bind::<SqlUuid, _>(job.id)
            .bind::<Timestamptz, _>(job.locked_at)
            .bind::<Text, _>(state)
            .bind::<BigInt, _>(delay)
            .bind::<Integer, _>(attempts)
            .bind::<Nullable<Binary>, _>(payload)
            .bind::<BigInt, _>(progress)
            .bind::<Nullable<Jsonb>, _>(result)
            .bind::<Nullable<Text>, _>(error)
            .bind::<BigInt, _>(TRACKED_LEASE_SECS)
            .get_result::<Transition>(db)
            .await.optional()?;
            if let (Some(change), Some(rows)) = (&change, page) {
                if change.state == "queued" {
                    diesel::sql_query("INSERT INTO job_result_pages (job_id, page, rows) VALUES ($1, $2, $3)")
                        .bind::<SqlUuid, _>(job.id)
                        .bind::<BigInt, _>(job.progress)
                        .bind::<Jsonb, _>(rows)
                        .execute(db)
                        .await?;
                }
            }
            Ok(change)
        }).await.map_err(internal)?;
        if let Some(change) = change {
            self.changed(
                job.id,
                owner,
                &change.state,
                change.attempts,
                change.progress as u64,
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
