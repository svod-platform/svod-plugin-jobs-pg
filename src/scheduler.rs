use anyhow::{Result, ensure};
use diesel::sql_types::{BigInt, Binary, Text, Uuid};
use diesel_async::RunQueryDsl;
use svod_kernel::migrations::Migration;

use super::PgJobQueue;

pub struct Schedule {
    pub name: &'static str,
    pub kind: &'static str,
    pub every_seconds: u32,
    pub payload: Vec<u8>,
}

impl Schedule {
    /// Atomically claim this interval and publish its job, even with multiple schedulers.
    pub async fn enqueue_due(&self, queue: &PgJobQueue) -> Result<bool> {
        ensure!(self.every_seconds > 0, "Zero interval: {}", self.name);
        let Some(_flight) = super::workers::Flight::start() else {
            return Ok(false);
        };
        ensure!(
            queue
                .handlers
                .lock()
                .map_err(|_| anyhow::anyhow!("Job handlers unavailable"))?
                .contains_key(self.kind),
            "No handler registered for {}",
            self.kind
        );
        let mut db = queue.pool.get().await?;
        if svod_kernel::runtime::draining() {
            return Ok(false);
        }
        // Claim the interval and enqueue the job in one command. If the insert fails, the marker is
        // rolled back too, allowing the next replica to retry the run.
        let inserted = diesel::sql_query(
            "WITH due AS (
                INSERT INTO job_schedules AS s (name, job_id, enqueued_at) VALUES ($1, $2, now())
                ON CONFLICT (name) DO UPDATE SET job_id = excluded.job_id, enqueued_at = excluded.enqueued_at
                WHERE s.enqueued_at <= now() - $3 * interval '1 second'
                  AND NOT EXISTS (SELECT 1 FROM jobs WHERE id = s.job_id)
                RETURNING job_id
             ) INSERT INTO jobs (id, kind, payload) SELECT job_id, $4, $5 FROM due"
        )
        .bind::<Text, _>(self.name)
        .bind::<Uuid, _>(uuid::Uuid::new_v4())
        .bind::<BigInt, _>(i64::from(self.every_seconds))
        .bind::<Text, _>(self.kind)
        .bind::<Binary, _>(self.payload.as_slice())
        .execute(&mut *db).await?;
        if inserted > 0 {
            svod_kernel::jobs::JobQueue::wake_after_commit(queue);
        }
        Ok(inserted > 0)
    }
}

pub const SCHEDULE_MIGRATIONS: &[Migration] = &[Migration::new(
    "2026-12-14-000000_job_schedules",
    "CREATE TABLE job_schedules (name text PRIMARY KEY, job_id uuid NOT NULL, enqueued_at timestamptz NOT NULL);",
)];

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{JobsPgPlugin, jobs};
    use anyhow::Context;
    use diesel::{ExpressionMethods, QueryDsl};
    use diesel_async::{SimpleAsyncConnection, pooled_connection::AsyncDieselConnectionManager};
    use svod_kernel::{diagnostics::Probe, platform::Platform, plugin::Plugin};
    use svod_kernel::{
        jobs::JobQueue,
        storage::{PgPool, Storage},
    };

    fn schedule(seconds: u32) -> Schedule {
        Schedule {
            name: "catalog",
            kind: "sync",
            every_seconds: seconds,
            payload: vec![42],
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL (SVOD_TEST_DATABASE_URL)"]
    async fn replicas_share_intervals_and_claims() -> Result<()> {
        let pool = PgPool::builder(AsyncDieselConnectionManager::new(std::env::var(
            "SVOD_TEST_DATABASE_URL",
        )?))
        .max_size(2)
        .build()?;
        let schema = format!("jobs_test_{}", uuid::Uuid::new_v4().simple());
        let mut db = pool.get().await?;
        db.batch_execute(&format!(
            "CREATE SCHEMA {schema}; SET search_path TO {schema}"
        ))
        .await?;
        let result: Result<()> = async {
            for m in JobsPgPlugin.migrations().iter().chain(SCHEDULE_MIGRATIONS) {
                db.batch_execute(m.sql).await?;
            }
            let mut other = pool.get().await?;
            other
                .batch_execute(&format!("SET search_path TO {schema}"))
                .await?;
            drop((other, db));
            let mut platform = Platform::new();
            platform.provide(Arc::new(Storage::Postgres(pool.clone())));
            JobsPgPlugin.provide_ports(&mut platform).await?;
            let queue = platform.get::<PgJobQueue>().context("missing queue")?;
            let plan = schedule(60);
            assert!(plan.enqueue_due(&queue).await.is_err());
            queue.register(
                "sync",
                Arc::new(|payload| {
                    Box::pin(async move {
                        ensure!(payload == [42]);
                        Ok(())
                    })
                }),
            );
            let (a, b) = tokio::try_join!(plan.enqueue_due(&queue), plan.enqueue_due(&queue))?;
            assert_ne!(a, b);
            let lanes = queue.check(60).await?;
            let system = lanes
                .iter()
                .find(|c| c.target == "system")
                .context("missing system lane")?;
            ensure!(system.metrics["ready"] == 1 && system.metrics["running"] == 0);
            let mut db = pool.get().await?;
            let mut other = pool.get().await?;
            let (a, b) = tokio::try_join!(queue.take(&mut db), queue.take(&mut other))?;
            assert_ne!(a.is_some(), b.is_some());
            let mut job = a.or(b).context("no job claimed")?;
            drop(other);
            assert!(!queue.cancel(job.id).await?);
            job.attempts = super::super::MAX_ATTEMPTS - 1;
            queue.fail(&mut db, &job, "offline").await?;
            db.batch_execute("UPDATE job_schedules SET enqueued_at = now() - interval '1 day'")
                .await?;
            assert!(!plan.enqueue_due(&queue).await?);
            let lanes = queue.check(60).await?;
            let system = lanes
                .iter()
                .find(|c| c.target == "system")
                .context("missing system lane")?;
            ensure!(system.metrics["dead_letters"] == 1 && system.metrics["ready"] == 0);
            let failed = queue.failed(10).await?;
            assert_eq!(failed.first().map(|j| j.id), Some(job.id));
            assert!(queue.retry(job.id).await?);
            assert!(queue.run_once().await?);
            assert!(plan.enqueue_due(&queue).await?);
            assert!(!plan.enqueue_due(&queue).await?);
            let id = jobs::table
                .filter(jobs::kind.eq("sync"))
                .select(jobs::id)
                .first(&mut *db)
                .await?;
            assert!(queue.cancel(id).await?);
            assert!(!queue.run_once().await?);
            Ok(())
        }
        .await;
        pool.get()
            .await?
            .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
            .await?;
        result
    }
}
