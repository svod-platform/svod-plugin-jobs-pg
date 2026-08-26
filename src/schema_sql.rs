//! Таблица очереди. Живёт у плагина, как и у всех остальных: ядро схемы не знает.
use svod_kernel::migrations::Migration;

pub const MIGRATIONS: &[Migration] = &[Migration::baseline(
    "2026-08-25-000000_jobs",
    "jobs",
    "CREATE TABLE jobs (
    id uuid NOT NULL,
    kind text NOT NULL,
    payload bytea NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    -- Когда пробовать. Повтор отодвигает это время, а не спит в процессе:
    -- перезапуск не должен обнулять паузу.
    run_at timestamp with time zone DEFAULT now() NOT NULL,
    -- Кто взял и когда. Пусто — свободно. Взятое воркером, который умер,
    -- освобождается по сроку (см. STUCK в lib.rs).
    locked_at timestamp with time zone,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT jobs_pkey PRIMARY KEY (id)
);
-- Выборка всегда одна: свободные, чей срок настал, по возрасту.
CREATE INDEX idx_jobs_ready ON jobs USING btree (run_at) WHERE locked_at IS NULL;",
)];
