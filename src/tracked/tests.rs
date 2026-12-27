use anyhow::{Context, Result, ensure};
use diesel_async::{SimpleAsyncConnection, pooled_connection::AsyncDieselConnectionManager};
use svod_kernel::{platform::Platform, plugin::Plugin};

use super::*;

async fn isolate() -> Result<(Arc<PgJobQueue>, String)> {
    let url =
        std::env::var("TEST_DATABASE_URL").or_else(|_| std::env::var("SVOD_TEST_DATABASE_URL"))?;
    let pool = PgPool::builder(AsyncDieselConnectionManager::new(url))
        .max_size(2)
        .build()?;
    let schema = format!("tracked_jobs_test_{}", Uuid::new_v4().simple());
    let mut db = pool.get().await?;
    db.batch_execute(&format!(
        "CREATE SCHEMA {schema}; SET search_path TO {schema}"
    ))
    .await?;
    let mut other = pool.get().await?;
    other
        .batch_execute(&format!("SET search_path TO {schema}"))
        .await?;
    for migration in JobsPgPlugin.migrations() {
        db.batch_execute(migration.sql).await?;
    }
    drop((other, db));
    let mut platform = Platform::new();
    platform.provide(Arc::new(Storage::Postgres(pool)));
    JobsPgPlugin.provide_ports(&mut platform).await?;
    let queue = platform.get::<PgJobQueue>().context("missing queue")?;
    Ok((queue, schema))
}

const POLICY: JobPolicy = JobPolicy {
    capacity: 1,
    max_attempts: 2,
    timeout_secs: 86_400,
};

fn submission(owner: &str, interactive: bool) -> Submission {
    Submission {
        kind: "tracked-test",
        owner: owner.into(),
        connection: "connection".into(),
        payload: vec![1],
        interactive,
        policy: POLICY,
    }
}

async fn ready(queue: &PgJobQueue, id: Uuid) -> Result<()> {
    let mut db = queue.pool.get().await?;
    diesel::sql_query("UPDATE jobs SET run_at = now() WHERE id = $1")
        .bind::<SqlUuid, _>(id)
        .execute(&mut *db)
        .await?;
    Ok(())
}

async fn drop_schema(queue: &PgJobQueue, schema: &str) -> Result<()> {
    queue
        .pool
        .get()
        .await?
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL (TEST_DATABASE_URL)"]
async fn tracked_jobs_postgres_submit_once_before_capacity() -> Result<()> {
    let (queue, schema) = isolate().await?;
    let result: Result<()> = async {
        let job = || Submission {
            kind: "plugin-host.operation.v1",
            ..submission("owner", false)
        };
        let key = format!("operation:{}", "a".repeat(246));
        ensure!(matches!(
            queue
                .submit_once(job(), &format!("{key}a"), "request-a")
                .await,
            Err(AppError::BadRequest(_))
        ));
        let id = queue.submit_once(job(), &key, "request-a").await?;
        ensure!(queue.submit_once(job(), &key, "request-a").await? == id);
        ensure!(matches!(
            queue.submit_once(job(), &key, "request-b").await,
            Err(AppError::Conflict(_))
        ));
        let next_key = Uuid::new_v4().to_string();
        ensure!(matches!(
            queue.submit_once(job(), &next_key, "request-a").await,
            Err(AppError::RateLimited(_))
        ));

        let claimed = {
            let mut db = queue.pool.get().await?;
            queue
                .take_class(&mut db, Some(3))
                .await?
                .context("operation not claimed")?
        };
        ensure!(claimed.id == id);
        ensure!(matches!(
            queue.cancel_tracked(id, "other").await,
            Err(AppError::NotFound)
        ));
        ensure!(queue.cancel_tracked(id, "owner").await?.state == "cancelled");
        queue
            .finish_tracked(
                &claimed,
                "owner",
                JobOutcome::Complete(json!({"late": true})),
            )
            .await?;
        let cancelled = queue.tracked(id, "owner").await?;
        ensure!(cancelled.state == "cancelled" && cancelled.result.is_none());

        // The rejected attempt left no receipt, and cancellation did not erase the first receipt.
        let next = queue.submit_once(job(), &next_key, "request-b").await?;
        ensure!(next != id && queue.submit_once(job(), &key, "request-a").await? == id);
        Ok(())
    }
    .await;
    drop_schema(&queue, &schema).await?;
    result
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL (TEST_DATABASE_URL)"]
async fn tracked_jobs_postgres_submit_once_parallel() -> Result<()> {
    let (queue, schema) = isolate().await?;
    let result: Result<()> = async {
        let key = "a".repeat(64);
        let (first, second) = tokio::join!(
            queue.submit_once(submission("owner", false), &key, "request"),
            queue.submit_once(submission("owner", false), &key, "request"),
        );
        let id = first?;
        ensure!(second? == id);
        ensure!(queue.cancel_tracked(id, "owner").await?.state == "cancelled");

        let other_owner = queue
            .submit_once(submission("other", false), &key, "request")
            .await?;
        ensure!(other_owner != id);
        ensure!(queue.cancel_tracked(other_owner, "other").await?.state == "cancelled");
        let other_kind = Submission {
            kind: "other-kind",
            ..submission("owner", false)
        };
        let other_kind_id = queue.submit_once(other_kind, &key, "request").await?;
        ensure!(other_kind_id != id);
        ensure!(queue.cancel_tracked(other_kind_id, "owner").await?.state == "cancelled");

        let key = Uuid::new_v4().to_string();
        let other_connection = Submission {
            connection: "other-connection".into(),
            ..submission("owner", false)
        };
        let (first, second) = tokio::join!(
            queue.submit_once(submission("owner", false), &key, "request-a"),
            queue.submit_once(other_connection, &key, "request-b"),
        );
        ensure!(matches!(
            (first, second),
            (Ok(_), Err(AppError::Conflict(_))) | (Err(AppError::Conflict(_)), Ok(_))
        ));
        Ok(())
    }
    .await;
    drop_schema(&queue, &schema).await?;
    result
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL (TEST_DATABASE_URL)"]
async fn tracked_jobs_postgres_checkpoint_delay_and_capacity() -> Result<()> {
    let (queue, schema) = isolate().await?;
    let result: Result<()> = async {
        let (one, two) = tokio::join!(
            queue.submit(submission("uid-a", true)),
            queue.submit(submission("uid-b", false)),
        );
        let (id, owner, other) = match (one, two) {
            (Ok(id), Err(AppError::RateLimited(_))) => (id, "uid-a", "uid-b"),
            (Err(AppError::RateLimited(_)), Ok(id)) => (id, "uid-b", "uid-a"),
            actual => anyhow::bail!("expected one bounded submission: {actual:?}"),
        };
        ensure!(matches!(
            queue.tracked(id, other).await,
            Err(AppError::NotFound)
        ));
        ensure!(matches!(
            queue.tracked_input(id, other).await,
            Err(AppError::NotFound)
        ));
        ensure!(matches!(
            queue.cancel_tracked(id, other).await,
            Err(AppError::NotFound)
        ));
        ensure!(matches!(
            queue.retry_tracked(id, other, POLICY).await,
            Err(AppError::NotFound)
        ));
        ensure!(!queue.cancel(id).await?);

        let times = Arc::new(AtomicUsize::new(0));
        queue.register_tracked(
            "tracked-test",
            Arc::new(move |run| {
                let n = times.fetch_add(1, Ordering::Relaxed);
                Box::pin(async move {
                    match (n, run.payload.as_slice(), run.progress) {
                        (0, [1], 0) => JobOutcome::Retry {
                            delay_secs: 3600,
                            error: "retry".into(),
                        },
                        (1, [1], 0) => JobOutcome::Defer(3600),
                        (2 | 4, [1], 0) => JobOutcome::Page {
                            payload: vec![2],
                            progress: 1,
                            rows: json!(["row"]),
                        },
                        (3, [2], 1) => JobOutcome::Fail("permanent".into()),
                        (5, [2], 1) => JobOutcome::Complete(json!({"pages": 1})),
                        _ => JobOutcome::Fail("unexpected checkpoint".into()),
                    }
                })
            }),
        );

        ensure!(queue.run_once().await?);
        ensure!(queue.tracked(id, owner).await?.attempts == 1);
        ensure!(!queue.run_once().await?);
        ready(&queue, id).await?;
        ensure!(queue.run_once().await?);
        ensure!(queue.tracked(id, owner).await?.attempts == 1);
        ensure!(!queue.run_once().await?);
        ready(&queue, id).await?;
        ensure!(queue.run_once().await?);
        let checkpoint = queue.tracked(id, owner).await?;
        ensure!(checkpoint.progress == 1 && checkpoint.attempts == 1);
        ensure!(crate::workers::purge_pages(&queue, 0).await? == 0);
        ensure!(queue.page(id, owner, 0).await? == json!(["row"]));
        ensure!(matches!(
            queue.page(id, other, 0).await,
            Err(AppError::NotFound)
        ));
        ensure!(queue.tracked_input(id, owner).await? == [1]);
        ensure!(queue.run_once().await?);
        ensure!(queue.tracked(id, owner).await?.state == "failed");
        ensure!(queue.failed(10).await?.is_empty());
        ensure!(!queue.retry(id).await?);

        let occupying = queue.submit(submission(other, true)).await?;
        ensure!(matches!(
            queue.retry_tracked(id, owner, POLICY).await,
            Err(AppError::RateLimited(_))
        ));
        ensure!(queue.page(id, owner, 0).await? == json!(["row"]));
        ensure!(crate::workers::purge_pages(&queue, 0).await? == 0);
        ensure!(queue.cancel_tracked(occupying, other).await?.state == "cancelled");
        let reset = queue.retry_tracked(id, owner, POLICY).await?;
        ensure!(
            reset.id == id && reset.progress == 0 && reset.attempts == 0 && reset.error.is_none()
        );
        ensure!(matches!(
            queue.page(id, owner, 0).await,
            Err(AppError::NotFound)
        ));
        ensure!(queue.run_once().await? && queue.run_once().await?);
        let completed = queue.cancel_tracked(id, owner).await?;
        ensure!(completed.state == "completed" && completed.result == Some(json!({"pages": 1})));
        ensure!(crate::workers::purge_pages(&queue, 3600).await? == 0);
        ensure!(queue.page(id, owner, 0).await? == json!(["row"]));
        {
            let mut db = queue.pool.get().await?;
            diesel::sql_query(
                "UPDATE jobs SET pages_completed_at = now() - interval '2 hours' WHERE id = $1",
            )
            .bind::<SqlUuid, _>(id)
            .execute(&mut *db)
            .await?;
        }
        ensure!(crate::workers::purge_pages(&queue, 3600).await? == 1);
        ensure!(matches!(
            queue.page(id, owner, 0).await,
            Err(AppError::NotFound)
        ));
        ensure!(queue.tracked(id, owner).await?.result == completed.result);
        Ok(())
    }
    .await;
    drop_schema(&queue, &schema).await?;
    result
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL (TEST_DATABASE_URL)"]
async fn reserved_workers_and_legacy_dead_letters() -> Result<()> {
    let (queue, schema) = isolate().await?;
    let result: Result<()> = async {
        queue.enqueue("system-test", vec![]).await?;
        let mut db = queue.pool.get().await?;
        ensure!(queue.take_class(&mut db, Some(2)).await?.is_none());
        queue.enqueue("dashboard.refresh", vec![]).await?;
        let dashboard = queue.take_class(&mut db, Some(2)).await?.context("dashboard job not claimed")?;
        ensure!(dashboard.kind == "dashboard.refresh");
        let system = queue.take_class(&mut db, Some(0)).await?.context("system job not claimed")?;
        ensure!(system.kind == "system-test");
        diesel::sql_query(
            "UPDATE jobs SET attempts = $2, locked_at = now() - interval '11 minutes' WHERE id = $1",
        )
        .bind::<SqlUuid, _>(system.id)
        .bind::<Integer, _>(MAX_ATTEMPTS - 1)
        .execute(&mut *db)
        .await?;
        let mut dead = queue.take_class(&mut db, Some(0)).await?.context("stale job not claimed")?;
        ensure!(dead.attempts == MAX_ATTEMPTS);
        ensure!(!queue.renew_legacy(&mut dead).await?);
        ensure!(queue.failed(10).await?.first().map(|job| job.id) == Some(system.id));
        ensure!(queue.retry_failed(system.id).await?);
        ensure!(!queue.discard_failed(system.id).await?);
        ensure!(!queue.retry_failed(dashboard.id).await?);
        Ok(())
    }.await;
    drop_schema(&queue, &schema).await?;
    result
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL (TEST_DATABASE_URL)"]
async fn tracked_jobs_postgres_fairness_fencing_and_expiry() -> Result<()> {
    let (queue, schema) = isolate().await?;
    let result: Result<()> = async {
        queue.enqueue("background", vec![]).await?;
        let id = queue.submit(submission("owner", true)).await?;
        queue.turns.store(0, Ordering::Relaxed);
        let mut db = queue.pool.get().await?;
        let old_job = queue.take(&mut db).await?.context("no background job")?;
        ensure!(old_job.kind == "background");
        let stale = queue.take(&mut db).await?.context("no interactive job")?;
        ensure!(stale.id == id);
        let mut other = queue.pool.get().await?;
        ensure!(queue.take(&mut other).await?.is_none());
        diesel::sql_query(
            "UPDATE jobs SET locked_at = now() - interval '20 minutes' WHERE id = $1",
        )
        .bind::<SqlUuid, _>(id)
        .execute(&mut *db)
        .await?;
        let fresh = queue
            .take(&mut other)
            .await?
            .context("lease not reclaimed")?;
        ensure!(fresh.id == id && fresh.attempts == 1);
        drop((other, db));
        queue
            .finish_tracked(
                &stale,
                "owner",
                JobOutcome::Page {
                    payload: vec![2],
                    progress: 1,
                    rows: json!(["stale"]),
                },
            )
            .await?;
        ensure!(matches!(
            queue.page(id, "owner", 0).await,
            Err(AppError::NotFound)
        ));
        ensure!(queue.cancel_tracked(id, "owner").await?.state == "cancelled");
        queue
            .finish_tracked(
                &fresh,
                "owner",
                JobOutcome::Complete(json!({"stale": true})),
            )
            .await?;
        ensure!(queue.tracked(id, "owner").await?.result.is_none());
        queue.retry_tracked(id, "owner", POLICY).await?;
        queue.register_tracked(
            "tracked-test",
            Arc::new(|_| Box::pin(async { JobOutcome::Defer(3600) })),
        );
        ensure!(queue.run_once().await?);
        let mut db = queue.pool.get().await?;
        diesel::sql_query("UPDATE jobs SET expires_at = now() WHERE id = $1")
            .bind::<SqlUuid, _>(id)
            .execute(&mut *db)
            .await?;
        drop(db);
        ensure!(queue.run_once().await?);
        let expired = queue.tracked(id, "owner").await?;
        ensure!(expired.state == "failed" && expired.attempts == 0);
        let mut next = submission("other", false);
        next.policy.max_attempts = 1;
        let next = queue.submit(next).await?;
        let mut db = queue.pool.get().await?;
        let claimed = queue.take(&mut db).await?.context("no job to abandon")?;
        ensure!(claimed.id == next);
        diesel::sql_query(
            "UPDATE jobs SET locked_at = now() - interval '20 minutes' WHERE id = $1",
        )
        .bind::<SqlUuid, _>(next)
        .execute(&mut *db)
        .await?;
        drop(db);
        ensure!(queue.run_once().await?);
        let exhausted = queue.tracked(next, "other").await?;
        ensure!(exhausted.state == "failed" && exhausted.attempts == 1);
        Ok(())
    }
    .await;
    drop_schema(&queue, &schema).await?;
    result
}
