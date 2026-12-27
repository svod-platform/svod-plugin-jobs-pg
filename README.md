# svod-plugin-jobs-pg

`JobsPgPlugin` stores jobs in PostgreSQL and starts a worker after handlers are registered. On retry, a handler may receive the same ID. Through `state.get::<PgJobQueue>()`, the application administrator can list `failed(limit)`, retry with `retry(id)`, or cancel an unclaimed job with `cancel(id)`.

`JobQueue::enqueue_in_transaction` accepts the connection of an open transaction. After a successful commit, call `wake_after_commit`. The queue does this itself for a regular `enqueue`.

`TrackedJobs` uses the same `jobs` table and the same four workers. Queries with an owner require a stable UID and a `JobPolicy`: the connection queue capacity, failure limit, and job duration in seconds. The duration covers waiting, execution, and retries. `retry_tracked` applies the current limits and starts from the original request. Check the owner's access to the source before reading the result.

Workers prioritize interactive jobs three times out of four, and when that lane is empty, take an available job from another category. Every five seconds, a worker renews its claim. After 20 seconds without renewal, another replica may take the job. The new page and the next read position are saved in one transaction. A handler may receive a page more than once, so external writes should distinguish retries by the pair of job ID and page number.

`svod-plugin-scheduler` owns the timer. Register `JobSchedulerPlugin` after `JobsPgPlugin` and register the `reports.refresh` handler through `JobQueue::register` in `wire`:

```rust
use svod_plugin_jobs_pg::Schedule;
use svod_plugin_scheduler::JobSchedulerPlugin;

let scheduler = JobSchedulerPlugin::new(vec![Schedule {
    name: "daily-reports",
    kind: "reports.refresh",
    every_seconds: 86_400,
    payload: Vec::new(),
}]);
```

The schedule name is unique across the entire database. The first run is immediate; subsequent runs are measured from the last enqueue. There will be no next run while a job is queued, running, or awaiting a manual retry. Replicas share one schedule record. After downtime, missed intervals are combined into a single run. Disabling `jobs-scheduler` does not delete queued jobs.

Requires `svod-kernel` version `0.4.x`.

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Applications built on SVOD may optionally include the attribution **Powered by SVOD**.
