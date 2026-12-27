# svod-plugin-jobs-pg

A durable PostgreSQL-backed implementation of SVOD's `JobQueue` and `TrackedJobs` ports. Use the application's existing database instead of deploying a separate job broker.

## Features

- Deferred ordinary jobs with automatic retries and administrator-managed dead letters.
- Owner-scoped tracked jobs, idempotent submission receipts and paginated results.
- Shared durable queue across replicas with lease recovery and configurable worker concurrency.
- Per-class scheduling lanes and optional event notifications for tracked state changes.
- Transactional enqueueing and graceful draining.

## Getting started

Register `JobsPgPlugin` in your product; a PostgreSQL-backed kernel `Storage` is required for the durable queue.

```rust
use svod_kernel::plugin::Plugin;
use svod_plugin_jobs_pg::JobsPgPlugin;

fn plugins() -> Vec<Box<dyn Plugin>> {
    vec![Box::new(JobsPgPlugin)]
}
```

Set `DATABASE_URL` for the host, apply migrations through the normal SVOD startup lifecycle, and register handlers during the product plugin's `wire` hook. With no database, no durable queue is provided. The kernel's ordinary enqueue helper may run work inline instead.

See the [queue guide](docs/guide.md) for handler registration, worker configuration, tracked jobs and the administrator API. For interval scheduling, use [svod-plugin-scheduler](https://github.com/svod-platform/svod-plugin-scheduler).

## Build from source

SVOD crates currently use sibling-directory Cargo path dependencies. Check out compatible source revisions together rather than assuming these modules are distributed as registry packages. This crate uses kernel 0.4.x and Rust edition 2024. The kernel uses svod-tracing 0.1.x.

Install a current stable Rust toolchain (including rustfmt and Clippy), and the native PostgreSQL development library if required by the kernel dependencies. For Debian or Ubuntu: `sudo apt-get install libpq-dev`.

From a new development directory:

```sh
git clone https://github.com/svod-platform/svod-tracing.git
git clone https://github.com/svod-platform/svod-kernel.git
git clone https://github.com/svod-platform/svod-plugin-jobs-pg.git
cd svod-plugin-jobs-pg
cargo test --all
```

For a product checked out as a sibling directory, add these entries to its `Cargo.toml`:

```toml
[dependencies]
svod-kernel = { version = "0.4", path = "../svod-kernel" }
svod-plugin-jobs-pg = { version = "0.3", path = "../svod-plugin-jobs-pg" }
```

For development, also run `cargo fmt --all -- --check` and `cargo clippy --all-targets --all-features -- -D warnings`.

See the [SVOD platform overview](https://github.com/svod-platform) for the architecture and complete module list.

See the [SVOD workspace setup and dependency map](https://github.com/svod-platform/.github/blob/main/docs/workspace.md) for the full source checkout.

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Applications built on SVOD may optionally include the attribution **Powered by SVOD**.
