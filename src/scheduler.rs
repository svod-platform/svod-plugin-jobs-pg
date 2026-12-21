use std::{collections::HashSet, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use diesel::sql_types::{BigInt, Binary, Text, Uuid};
use diesel_async::RunQueryDsl;
use svod_kernel::{
    AppState,
    migrations::Migration,
    platform::{Platform, Port},
    plugin::{Plugin, PluginDep, PluginManifest},
};

use super::PgJobQueue;

pub struct Schedule {
    pub name: &'static str,
    pub kind: &'static str,
    pub every_seconds: u32,
    pub payload: Vec<u8>,
}

pub struct JobSchedulerPlugin(Arc<[Schedule]>);

impl JobSchedulerPlugin {
    pub fn new(schedules: Vec<Schedule>) -> Result<Self> {
        ensure!(!schedules.is_empty(), "No schedules configured");
        let mut names = HashSet::new();
        for schedule in &schedules {
            ensure!(
                !schedule.name.trim().is_empty() && !schedule.kind.trim().is_empty(),
                "Empty schedule name or job kind"
            );
            ensure!(
                names.insert(schedule.name),
                "Duplicate schedule: {}",
                schedule.name
            );
            ensure!(
                schedule.every_seconds > 0,
                "Zero interval: {}",
                schedule.name
            );
        }
        Ok(Self(schedules.into()))
    }
}

impl Schedule {
    async fn enqueue_due(&self, queue: &PgJobQueue) -> Result<bool> {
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
        // В одной команде захватываем интервал и ставим задание. При сбое вставки
        // отметка тоже откатывается, следующая реплика сможет повторить запуск.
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
            queue.wakeup.notify_one();
        }
        Ok(inserted > 0)
    }
}

const MIGRATIONS: &[Migration] = &[Migration::new(
    "2026-12-14-000000_job_schedules",
    "CREATE TABLE job_schedules (name text PRIMARY KEY, job_id uuid NOT NULL, enqueued_at timestamptz NOT NULL);",
)];

#[async_trait::async_trait]
impl Plugin for JobSchedulerPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: "jobs-scheduler",
            name: "Периодические задания",
            version: env!("CARGO_PKG_VERSION"),
            kernel: "0.4",
            default_enabled: true,
            deps: &[PluginDep {
                id: "jobs-pg",
                version: "0.3",
            }],
            requires: &[PgJobQueue::NAME],
            provides: &[],
            features: &["jobs-scheduler"],
        }
    }

    fn migrations(&self) -> &'static [Migration] {
        MIGRATIONS
    }

    fn routes(&self) -> axum::Router<AppState> {
        axum::Router::new()
    }

    async fn provide_ports(&self, platform: &mut Platform) -> Result<()> {
        platform
            .get::<PgJobQueue>()
            .context("Register JobsPgPlugin with PostgreSQL before the scheduler")?;
        Ok(())
    }

    fn wire(&self, state: &AppState) {
        let weak = Arc::downgrade(state);
        let schedules = self.0.clone();
        tokio::spawn(async move {
            let poll = schedules.iter().fold(super::POLL, |poll, schedule| {
                poll.min(Duration::from_secs(u64::from(schedule.every_seconds)))
            });
            let mut tick = tokio::time::interval(poll);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                let Some(queue) = weak.upgrade().and_then(|state| state.get::<PgJobQueue>()) else {
                    break;
                };
                for schedule in schedules.iter() {
                    if let Err(error) = schedule.enqueue_due(&queue).await {
                        tracing::warn!(schedule = schedule.name, %error, "Не удалось поставить периодическое задание");
                    }
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{JobsPgPlugin, jobs};
    use diesel::{ExpressionMethods, QueryDsl};
    use diesel_async::{SimpleAsyncConnection, pooled_connection::AsyncDieselConnectionManager};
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

    #[test]
    fn rejects_ambiguous_intervals() {
        assert!(JobSchedulerPlugin::new(vec![schedule(0)]).is_err());
        assert!(JobSchedulerPlugin::new(vec![schedule(10), schedule(20)]).is_err());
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
            for m in JobsPgPlugin.migrations().iter().chain(MIGRATIONS) {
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
