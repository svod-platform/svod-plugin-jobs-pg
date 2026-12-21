//! Очередь работ на Postgres — реализация порта `JobQueue`.
//!
//! Почему Postgres, а не Rabbit. База у продукта уже есть, а брокер — это ещё
//! одна служба, которую надо поднять, следить и чинить. При наших объёмах
//! (десятки заданий в час) опрос таблицы раз в несколько секунд стоит меньше,
//! чем эксплуатация брокера. Rabbit станет второй реализацией этого же порта,
//! когда объём того потребует, — вызывающий код не изменится.
//!
//! Что гарантируется: задание переживает перезапуск, выполняется хотя бы один
//! раз, при ошибке повторяется с растущей паузой, после [`MAX_ATTEMPTS`] попыток
//! остаётся в таблице с последней ошибкой — чтобы человек увидел, а не чтобы
//! исчезло.
//!
//! Чего НЕ гарантируется: ровно один раз. Воркер может умереть между
//! выполнением и удалением строки, и задание повторится. Обработчик должен это
//! переживать — как и в любой очереди, где нет распределённой транзакции.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Once};

use async_trait::async_trait;
use diesel::prelude::*;
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff::{SignedDuration, Timestamp};
use svod_kernel::error::{ApiResult, AppError};
use svod_kernel::jobs::{JobHandler, JobQueue};
use svod_kernel::platform::Port;
use svod_kernel::storage::PgPool;
use svod_kernel::storage::Storage;

mod scheduler;
pub mod schema_sql;
pub use scheduler::{JobSchedulerPlugin, Schedule};

/// Подключается наличием базы. Нет `DATABASE_URL` — очереди нет: `enqueue`
/// в ядре выполнит работу на месте.
const DATABASE_URL: &str = "DATABASE_URL";

/// Сколько раз пробуем, прежде чем отложить задание насовсем.
const MAX_ATTEMPTS: i32 = 5;

/// Как часто заглядываем в таблицу. Секунды, а не миллисекунды: очередь здесь
/// для надёжности, а не для мгновенности.
const POLL: std::time::Duration = std::time::Duration::from_secs(5);

/// Через сколько считаем взятое задание брошенным (воркер умер, не сняв замок).
/// Больше самого долгого разумного задания — иначе живое возьмут дважды.
const STUCK_MIN: i64 = 10;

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

/// Пауза перед следующей попыткой: 1, 2, 4, 8… минут.
///
/// Растущая, а не постоянная: если внешняя служба лежит, частые повторы её
/// добивают и заодно забивают журнал. Первая пауза короткая — большинство сбоев
/// мгновенные (моргнула сеть).
fn backoff_min(attempts: i32) -> i64 {
    1 << attempts.clamp(0, 6)
}

fn internal<E: std::fmt::Display>(e: E) -> AppError {
    AppError::Internal(format!("очередь: {e}"))
}

pub struct PgJobQueue {
    pool: PgPool,
    handlers: Mutex<HashMap<&'static str, JobHandler>>,
    wakeup: tokio::sync::Notify,
    started: Once,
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
        self.wakeup.notify_one();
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
        let mut db = self.pool.get().await.map_err(internal)?;
        jobs::table
            .filter(jobs::attempts.ge(MAX_ATTEMPTS))
            .order((jobs::run_at.desc(), jobs::id.asc()))
            .limit(i64::from(limit))
            .select(JobStatus::as_select())
            .load(&mut *db)
            .await
            .map_err(internal)
    }

    pub async fn retry(&self, id: uuid::Uuid) -> ApiResult<bool> {
        let mut db = self.pool.get().await.map_err(internal)?;
        let changed = diesel::update(
            jobs::table
                .find(id)
                .filter(jobs::locked_at.is_null())
                .filter(jobs::attempts.gt(0)),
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
            self.wakeup.notify_one();
        }
        Ok(changed != 0)
    }

    pub async fn cancel(&self, id: uuid::Uuid) -> ApiResult<bool> {
        let mut db = self.pool.get().await.map_err(internal)?;
        diesel::delete(jobs::table.find(id).filter(jobs::locked_at.is_null()))
            .execute(&mut *db)
            .await
            .map(|count| count != 0)
            .map_err(internal)
    }

    /// Взять одно задание: свободное, чей срок настал, либо брошенное.
    ///
    /// `FOR UPDATE SKIP LOCKED` — чтобы два воркера не взяли одно и то же и при
    /// этом не ждали друг друга.
    async fn take(&self, conn: &mut AsyncPgConnection) -> ApiResult<Option<JobRow>> {
        // Выбор и захват должны завершаться в одной транзакции.
        diesel::sql_query(
            "WITH ready AS (
                SELECT id FROM jobs
                WHERE run_at <= now() AND attempts < $1
                  AND (locked_at IS NULL OR locked_at < now() - $2 * interval '1 minute')
                ORDER BY run_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
             )
             UPDATE jobs j SET locked_at = now() FROM ready WHERE j.id = ready.id
             RETURNING j.id, j.kind, j.payload, j.attempts, j.locked_at",
        )
        .bind::<diesel::sql_types::Integer, _>(MAX_ATTEMPTS)
        .bind::<diesel::sql_types::BigInt, _>(STUCK_MIN)
        .get_result(conn)
        .await
        .optional()
        .map_err(internal)
    }

    async fn run_once(&self) -> ApiResult<bool> {
        let mut conn = self.pool.get().await.map_err(internal)?;
        let Some(mut job) = self.take(&mut conn).await? else {
            return Ok(false);
        };
        let handler = self
            .handlers
            .lock()
            .ok()
            .and_then(|g| g.get(job.kind.as_str()).cloned());
        let Some(handler) = handler else {
            // Обработчика нет — не крутим впустую: отодвигаем и пишем причину.
            // Так бывает при выкате, когда задание пришло от новой версии.
            tracing::warn!("очередь: нет обработчика для «{}»", job.kind);
            self.fail(&mut conn, &job, "нет обработчика").await?;
            return Ok(true);
        };
        // The handler may need the only connection in a small pool.
        drop(conn);
        let result = handler(std::mem::take(&mut job.payload)).await;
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

    async fn fail(&self, conn: &mut AsyncPgConnection, job: &JobRow, err: &str) -> ApiResult<()> {
        let attempts = job.attempts + 1;
        let next = Timestamp::now() + SignedDuration::from_mins(backoff_min(attempts));
        if attempts >= MAX_ATTEMPTS {
            tracing::error!(
                "очередь: «{}» не выполнено за {attempts} попыток, оставляю в таблице: {err}",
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
            name: "Очередь работ (Postgres)",
            deps: &[],
            default_enabled: true,
            requires: &[Storage::NAME],
            // Объявляем ровно при том условии, при котором ниже и регистрируем.
            // Без этого приложение вообще не поднималось без базы: платформа
            // видела обещанный порт, не находила его в реестре и отказывалась
            // собирать сборку. Соседи (files, files-s3, cache-redis) написаны
            // так же — этот плагин из них выбивался.
            provides: if svod_kernel::config::str_var(DATABASE_URL).is_some() {
                &[<dyn JobQueue as Port>::NAME, PgJobQueue::NAME]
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
        axum::Router::new()
    }

    async fn provide_ports(
        &self,
        platform: &mut svod_kernel::platform::Platform,
    ) -> anyhow::Result<()> {
        let storage = platform.require::<Storage>();
        let Some(pool) = storage.pool() else {
            // Без базы (демо-режим) очереди нет: вызывающие выполнят сами.
            return Ok(());
        };
        let q = Arc::new(PgJobQueue {
            pool: pool.clone(),
            handlers: Mutex::new(HashMap::new()),
            wakeup: tokio::sync::Notify::new(),
            started: Once::new(),
        });
        platform.provide(q.clone()).provide::<dyn JobQueue>(q);
        Ok(())
    }

    fn configure(
        &self,
        state: &svod_kernel::AppState,
        _: &svod_kernel::domain::settings::Settings,
    ) {
        let Some(queue) = state.get::<PgJobQueue>() else {
            return;
        };
        // configure идёт после wire всех обработчиков и повторяется при смене настроек.
        queue.started.call_once(|| {
            let weak = Arc::downgrade(state);
            tokio::spawn(async move {
                loop {
                    let Some(worker) = weak.upgrade().and_then(|state| state.get::<PgJobQueue>())
                    else {
                        break;
                    };
                    match worker.run_once().await {
                        // Была работа — сразу за следующей, очередь могла накопиться.
                        Ok(true) => continue,
                        Ok(false) => {}
                        Err(e) => tracing::warn!("очередь: проход не удался: {e}"),
                    }
                    tokio::select! {
                        _ = tokio::time::sleep(POLL) => (),
                        _ = worker.wakeup.notified() => (),
                    }
                }
            });
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Пауза растёт, а не остаётся постоянной: частые повторы добивают лежащую
    /// службу и забивают журнал. И не растёт бесконечно — потолок обязателен.
    #[test]
    fn retry_backoff_grows_until_capped() {
        assert_eq!(backoff_min(1), 2);
        assert_eq!(backoff_min(2), 4);
        assert!(backoff_min(3) < backoff_min(4), "должна расти");
        assert_eq!(backoff_min(50), backoff_min(6), "потолок держится");
    }

    /// Первая попытка не должна ждать долго: большинство сбоев мгновенные.
    #[test]
    fn first_retry_has_short_delay() {
        assert!(backoff_min(0) <= 1);
    }

    /// Обещание порта должно совпадать с тем, что плагин реально кладёт в
    /// реестр. Разошлись — приложение не поднимется вовсе, а не потеряет
    /// очередь: платформа проверяет это на старте.
    ///
    /// Тест держит переменную окружения при себе: гоняется в одиночку
    /// (`--test-threads=1` не нужен, обе ветки проверяются последовательно).
    #[test]
    fn declared_port_matches_registration_condition() {
        use svod_kernel::plugin::Plugin;
        let original = std::env::var(DATABASE_URL).ok();

        unsafe { std::env::remove_var(DATABASE_URL) };
        assert!(
            JobsPgPlugin.manifest().provides.is_empty(),
            "без базы порт не регистрируется — значит и обещать его нельзя"
        );

        unsafe { std::env::set_var(DATABASE_URL, "postgres://localhost/x") };
        assert_eq!(
            JobsPgPlugin.manifest().provides,
            &[<dyn JobQueue as Port>::NAME, PgJobQueue::NAME],
            "с базой очередь есть и должна быть объявлена"
        );

        match original {
            Some(v) => unsafe { std::env::set_var(DATABASE_URL, v) },
            None => unsafe { std::env::remove_var(DATABASE_URL) },
        }
    }
}
