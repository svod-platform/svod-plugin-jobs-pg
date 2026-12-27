use std::{
    sync::{
        Arc, Mutex, PoisonError, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use diesel::{
    QueryableByName, sql_query,
    sql_types::{BigInt, Bool},
};
use diesel_async::RunQueryDsl;
use svod_kernel::{AppState, config::str_var, runtime};
use tokio::sync::Notify;

use super::{POLL, PgJobQueue};

// IDs match the generated column in the execution-class migration.
const CLASSES: [&str; 8] = [
    "system",
    "interactive",
    "dashboard",
    "integration",
    "import",
    "workflow",
    "history",
    "export",
];
// One turn per bulk class per cycle; shared workers give extra turns to latency-sensitive work.
pub(super) const TURNS: [i16; 20] = [0, 1, 2, 3, 1, 5, 2, 1, 4, 3, 1, 2, 6, 1, 3, 7, 1, 2, 0, 5];
const SAMPLE: Duration = Duration::from_secs(2);
const CLEANUP_INTERVAL: Duration = Duration::from_secs(60);
const MAX_CONFIGURED_WORKERS: usize = 128;

static IN_FLIGHT: Mutex<usize> = Mutex::new(0);
static IDLE: Notify = Notify::const_new();

pub(super) struct Flight;

impl Flight {
    pub(super) fn start() -> Option<Self> {
        let mut count = IN_FLIGHT.lock().unwrap_or_else(PoisonError::into_inner);
        if runtime::draining() {
            return None;
        }
        *count += 1;
        Some(Self)
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        let mut count = IN_FLIGHT.lock().unwrap_or_else(PoisonError::into_inner);
        *count -= 1;
        if *count == 0 {
            IDLE.notify_waiters();
        }
    }
}

/// Wait for local job claims, handlers, schedules and maintenance to finish after draining starts.
pub async fn wait_idle() {
    loop {
        let idle = IDLE.notified();
        tokio::pin!(idle);
        idle.as_mut().enable();
        if *IN_FLIGHT.lock().unwrap_or_else(PoisonError::into_inner) == 0 {
            return;
        }
        idle.await;
    }
}

pub(super) struct Config {
    min: usize,
    max: usize,
    reserved: Vec<i16>,
    retention: i64,
}

fn integer(name: &str, default: usize) -> anyhow::Result<usize> {
    match str_var(name) {
        Some(value) => value
            .parse()
            .map_err(|_| anyhow::anyhow!("{name} must be a nonnegative integer")),
        None => Ok(default),
    }
}

impl Config {
    pub(super) fn read() -> anyhow::Result<Self> {
        let min = integer("SVOD_JOB_WORKERS_MIN", 5)?;
        let max = integer("SVOD_JOB_WORKERS_MAX", 16)?;
        let reservations = str_var("SVOD_JOB_WORKERS_RESERVED");
        let mut reserved = Vec::new();
        let configured = reservations
            .as_deref()
            .unwrap_or("interactive,dashboard,workflow");
        for name in configured
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty() && configured != "none")
        {
            let class = CLASSES
                .iter()
                .position(|class| *class == name)
                .ok_or_else(|| {
                    anyhow::anyhow!("SVOD_JOB_WORKERS_RESERVED: unknown class {name}")
                })?;
            reserved.push(class as i16);
        }
        anyhow::ensure!(
            reserved.len() < min && min <= max && max <= MAX_CONFIGURED_WORKERS,
            "Worker counts must satisfy reservations < SVOD_JOB_WORKERS_MIN <= SVOD_JOB_WORKERS_MAX <= {MAX_CONFIGURED_WORKERS}"
        );
        let retention = integer("SVOD_JOB_RESULT_RETENTION_SECS", 7 * 24 * 60 * 60)?;
        anyhow::ensure!(
            retention <= 365 * 24 * 60 * 60,
            "SVOD_JOB_RESULT_RETENTION_SECS must be at most one year (0 disables cleanup)"
        );
        Ok(Self {
            min,
            max,
            reserved,
            retention: retention as i64,
        })
    }
}

#[derive(QueryableByName)]
struct Pressure {
    #[diesel(sql_type = BigInt)]
    ready: i64,
    #[diesel(sql_type = Bool)]
    delayed: bool,
}

async fn pressure(queue: &PgJobQueue) -> anyhow::Result<Pressure> {
    let mut db = queue.pool.get().await?;
    Ok(sql_query(
        "SELECT count(*) AS ready,
                COALESCE(min(ready_at) <= (now() AT TIME ZONE 'UTC') - interval '2 seconds', false) AS delayed
         FROM (
           SELECT ready_at FROM jobs WHERE ready_at <= now() AT TIME ZONE 'UTC' ORDER BY ready_at LIMIT $1
         ) work",
    )
    .bind::<BigInt, _>((queue.config.max * 4) as i64)
    .get_result(&mut *db)
    .await?)
}

#[async_trait::async_trait]
impl svod_kernel::diagnostics::Probe for PgJobQueue {
    async fn check(&self, _: i64) -> anyhow::Result<Vec<svod_kernel::diagnostics::Check>> {
        use svod_kernel::diagnostics::{Check, Status};

        #[derive(QueryableByName)]
        struct Lane {
            #[diesel(sql_type = diesel::sql_types::SmallInt)]
            class: i16,
            #[diesel(sql_type = BigInt)]
            ready: i64,
            #[diesel(sql_type = BigInt)]
            running: i64,
            #[diesel(sql_type = BigInt)]
            delayed: i64,
            #[diesel(sql_type = BigInt)]
            retries: i64,
            #[diesel(sql_type = BigInt)]
            oldest: i64,
            #[diesel(sql_type = BigInt)]
            dead: i64,
        }

        // Match the worker's indexed eligibility expression, including abandoned leases.
        let rows = sql_query(
            "WITH lanes AS (
                SELECT execution_class, locked_at, attempts, ready_at,
                       ready_at <= now() AT TIME ZONE 'UTC' AS due
                FROM jobs WHERE ready_at IS NOT NULL
             ), totals AS (
                SELECT execution_class, count(*) FILTER (WHERE due) ready,
                       count(*) FILTER (WHERE NOT due AND locked_at IS NOT NULL) running,
                       count(*) FILTER (WHERE NOT due AND locked_at IS NULL) delayed,
                       count(*) FILTER (WHERE attempts > 0) retries,
                       floor(extract(epoch FROM (now() AT TIME ZONE 'UTC'
                           - min(ready_at) FILTER (WHERE due))))::bigint oldest
                FROM lanes GROUP BY execution_class
             ), dlq AS (
                SELECT execution_class, count(*) dead FROM jobs
                WHERE owner IS NULL AND attempts >= $1 AND locked_at IS NULL
                GROUP BY execution_class
             )
             SELECT n::smallint AS class, coalesce(ready,0) ready, coalesce(running,0) running,
                    coalesce(delayed,0) delayed, coalesce(retries,0) retries,
                    coalesce(oldest,0) oldest, coalesce(dead,0) dead
             FROM generate_series(0,7) n
             LEFT JOIN totals ON totals.execution_class = n
             LEFT JOIN dlq ON dlq.execution_class = n ORDER BY n",
        )
        .bind::<diesel::sql_types::Integer, _>(super::MAX_ATTEMPTS)
        .load::<Lane>(&mut *self.pool.get().await?)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| {
                let status = if row.dead > 0 {
                    Status::Degraded
                } else {
                    Status::Healthy
                };
                Check::new(CLASSES[row.class as usize], status)
                    .measure("ready", row.ready)
                    .measure("running", row.running)
                    .measure("delayed", row.delayed)
                    .measure("retrying", row.retries)
                    .measure("oldest_ready_seconds", row.oldest)
                    .measure("dead_letters", row.dead)
            })
            .collect())
    }
}

#[derive(Default)]
struct Scale {
    high: u8,
    low: u8,
}

impl Scale {
    fn sample(
        &mut self,
        current: usize,
        min: usize,
        max: usize,
        demand: usize,
        delayed: bool,
    ) -> usize {
        if demand > current && (delayed || demand >= current * 2) {
            self.low = 0;
            self.high += 1;
            if self.high == 2 {
                self.high = 0;
                return (current + 1).min(max);
            }
        } else if demand < current {
            self.high = 0;
            self.low += 1;
            if self.low == 5 {
                self.low = 0;
                return current.saturating_sub(1).max(min);
            }
        } else {
            *self = Self::default();
        }
        current
    }
}

struct Busy<'a>(&'a AtomicUsize);

impl Drop for Busy<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(super) fn start(state: &AppState, queue: &PgJobQueue) {
    if runtime::workers_enabled() {
        svod_kernel::telemetry::gauge("job_queue", "workers", queue.config.min as i64);
        let desired = Arc::new(AtomicUsize::new(queue.config.min));
        let busy = Arc::new(AtomicUsize::new(0));
        for slot in 0..queue.config.max {
            tokio::spawn(work(
                Arc::downgrade(state),
                slot,
                desired.clone(),
                busy.clone(),
            ));
        }
        if queue.config.min < queue.config.max {
            tokio::spawn(scale(Arc::downgrade(state), desired, busy));
        }
    }
    if runtime::scheduling_enabled() && queue.config.retention > 0 {
        tokio::spawn(clean(Arc::downgrade(state)));
    }
}

async fn work(
    state: Weak<svod_kernel::platform::Platform>,
    slot: usize,
    desired: Arc<AtomicUsize>,
    busy: Arc<AtomicUsize>,
) {
    while !runtime::draining() {
        let Some(queue) = state.upgrade().and_then(|state| state.get::<PgJobQueue>()) else {
            return;
        };
        let notified = queue.wakeup.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if slot < desired.load(Ordering::Relaxed) {
            let Some(_flight) = Flight::start() else {
                return;
            };
            let reserved = queue.config.reserved.get(slot).copied();
            let _busy = reserved.is_none().then(|| {
                busy.fetch_add(1, Ordering::Relaxed);
                Busy(&busy)
            });
            match queue.run_class(reserved).await {
                Ok(true) => continue,
                Ok(false) => (),
                Err(error) => tracing::warn!(%error, "Job worker pass failed"),
            }
        }
        tokio::select! {
            _ = runtime::shutdown() => return,
            _ = tokio::time::sleep(POLL) => (),
            _ = &mut notified => (),
        }
    }
}

async fn scale(
    state: Weak<svod_kernel::platform::Platform>,
    desired: Arc<AtomicUsize>,
    busy: Arc<AtomicUsize>,
) {
    let mut scale = Scale::default();
    loop {
        tokio::select! {
            _ = runtime::shutdown() => return,
            _ = tokio::time::sleep(SAMPLE) => (),
        }
        let Some(queue) = state.upgrade().and_then(|state| state.get::<PgJobQueue>()) else {
            return;
        };
        let Some(_flight) = Flight::start() else {
            return;
        };
        match pressure(&queue).await {
            Ok(pressure) => {
                svod_kernel::telemetry::gauge("job_queue", "ready", pressure.ready);
                let current = desired.load(Ordering::Relaxed);
                let demand = queue.config.reserved.len()
                    + busy.load(Ordering::Relaxed)
                    + pressure.ready as usize;
                let next = scale.sample(
                    current,
                    queue.config.min,
                    queue.config.max,
                    demand,
                    pressure.delayed,
                );
                if current != next {
                    desired.store(next, Ordering::Relaxed);
                    svod_kernel::telemetry::gauge("job_queue", "workers", next as i64);
                    tracing::info!(
                        workers = next,
                        ready = pressure.ready,
                        "Adjusted job worker concurrency"
                    );
                    if next > current {
                        queue.wakeup.notify_waiters();
                    }
                }
            }
            Err(error) => {
                scale = Scale::default();
                tracing::warn!(%error, "Could not sample job queue pressure");
            }
        }
    }
}

pub(super) async fn purge_pages(queue: &PgJobQueue, retention: i64) -> anyhow::Result<u64> {
    #[derive(QueryableByName)]
    struct Purged {
        #[diesel(sql_type = BigInt)]
        pages: i64,
    }
    let mut db = queue.pool.get().await?;
    let row: Purged = sql_query(
        "WITH due AS MATERIALIZED (
            SELECT id FROM jobs
            WHERE pages_completed_at <= now() - $1 * interval '1 second'
            ORDER BY pages_completed_at, id LIMIT 16 FOR UPDATE SKIP LOCKED
         ), removed AS (
            DELETE FROM job_result_pages p USING (
                SELECT d.id, pages.page FROM due d CROSS JOIN LATERAL (
                    SELECT page FROM job_result_pages WHERE job_id = d.id ORDER BY page LIMIT 128
                ) pages
            ) batch WHERE p.job_id = batch.id AND p.page = batch.page RETURNING p.job_id
         ), finished AS (
            UPDATE jobs SET pages_completed_at = NULL WHERE id IN (
                SELECT d.id FROM due d LEFT JOIN removed r ON r.job_id = d.id
                GROUP BY d.id HAVING count(r.job_id) < 128
            )
         ) SELECT count(*) AS pages FROM removed",
    )
    .bind::<BigInt, _>(retention)
    .get_result(&mut *db)
    .await?;
    Ok(row.pages as u64)
}

async fn clean(state: Weak<svod_kernel::platform::Platform>) {
    let mut tick = tokio::time::interval(CLEANUP_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = runtime::shutdown() => return,
            _ = tick.tick() => (),
        }
        let Some(queue) = state.upgrade().and_then(|state| state.get::<PgJobQueue>()) else {
            return;
        };
        let Some(_flight) = Flight::start() else {
            return;
        };
        if let Err(error) = purge_pages(&queue, queue.config.retention).await {
            tracing::warn!(%error, "Could not purge retained job results");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sustained_pressure_scales_up_and_a_quiet_period_scales_down() {
        let mut scale = Scale::default();
        assert_eq!(scale.sample(4, 3, 5, 10, true), 4);
        assert_eq!(scale.sample(4, 3, 5, 4, false), 4);
        assert_eq!(scale.sample(4, 3, 5, 5, true), 4);
        assert_eq!(scale.sample(4, 3, 5, 5, true), 5);
        for _ in 0..4 {
            assert_eq!(scale.sample(5, 3, 5, 0, false), 5);
        }
        assert_eq!(scale.sample(5, 3, 5, 0, false), 4);
        for _ in 0..10 {
            assert_eq!(scale.sample(3, 3, 5, 0, false), 3);
            // Demand at ceiling never exceeds the configured maximum.
            assert_eq!(scale.sample(5, 3, 5, 20, true), 5);
        }
    }
}
