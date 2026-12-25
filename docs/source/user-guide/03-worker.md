# Spawning workers

A `Worker` is a gRPC server that executes a fragment of a distributed plan. The
coordinating context hands each worker a serialized piece of the plan; the worker
runs it and streams the results back. Concretely, a worker:

- receives serialized execution plans over gRPC,
- decodes them using protobuf and any user-provided codecs,
- executes them on the local DataFusion runtime,
- streams the results back as Arrow record batches.

A worker is just a [Tonic](https://github.com/hyperium/tonic) service you spawn
on a port, so you can run it on its own or mount it onto a gRPC server you already
have.

## The default worker

`Worker::default()` covers the basic case — no custom functions or nodes:

```rust
use datafusion_distributed::Worker;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let worker = Worker::default();

    Server::builder()
        .add_service(worker.into_worker_server())
        .serve(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8000))
        .await?;

    Ok(())
}
```

`into_worker_server()` builds a `WorkerServiceServer` ready to add as a Tonic
service.

## Customizing the session

Most deployments need more than the default — custom UDFs, execution nodes, or
config options. Build the worker with `Worker::from_session_builder`, passing a
`WorkerSessionBuilder` that sets up the `SessionState` each query runs in:

```rust
async fn build_state(ctx: WorkerQueryContext) -> Result<SessionState, DataFusionError> {
    Ok(ctx
        .builder
        .with_scalar_functions(vec![your_custom_udf()])
        .build())
}

let worker = Worker::from_session_builder(build_state);
```

A `WorkerSessionBuilder` is any closure or type implementing:

```rust
#[async_trait]
pub trait WorkerSessionBuilder {
    async fn build_session_state(
        &self,
        ctx: WorkerQueryContext,
    ) -> Result<SessionState, DataFusionError>;
}
```

It receives a `WorkerQueryContext` with two fields:

- `builder` — a pre-populated `SessionStateBuilder` where you inject your custom
  UDFs, codecs, optimizer rules, config extensions, and so on.
- `headers` — the HTTP headers from the incoming request, handy for metadata like
  authentication tokens or per-query configuration.

```{note}
A worker only *executes* fragments — it never plans queries. So it needs your
codecs (to decode any custom nodes) but **not** the distributed planner or
`WorkerResolver`, which are coordinating-context concerns. Registering codecs is
covered in
[Distribute a custom ExecutionPlan](04-distribute-custom-plan.md).
```

## Task lifetime

The coordinator keeps a control channel open for each task. When that channel
ends, the worker sends any final reports and releases its cached plan and session
context. Partition streams and task contexts already returned to consumers keep
their own references until their owners release them.

## Task admission

A worker can bound the number of concurrently active tasks with a
`WorkerAdmissionController`:

```rust
let admission = WorkerAdmissionController::try_new(
    Some(Arc::clone(&memory_monitor)),
    WorkerAdmissionConfig {
        soft_max_active_tasks: 32,
        hard_max_active_tasks: 64,
        ..Default::default()
    },
)?;

let worker = Worker::default()
    .with_memory_monitor(memory_monitor)
    .with_admission_controller(admission);
```

The limits are absolute counts of active `TaskKey`s, not CPU cores:

- `soft_max_active_tasks` (default 32) is the admission threshold for normal
  queries. New or non-oldest queries wait when the worker is at or above it.
- `hard_max_active_tasks` (default 64) is the absolute ceiling. The oldest query
  may exceed soft up to hard; at hard it fails fast with `Overloaded` while
  younger queries remain queued. `hard` must be greater than or equal to `soft`.
  Set both to zero to disable task-count admission.
- `queue_size` (default 256) bounds queued distinct task keys.
- `admission_wait_timeout` (default 60 seconds) bounds how long a queued request
  waits for admission.

Size the limits from the worker's observed concurrent task count and pipeline
shape, not from CPU count. The hard limit should cover the deepest same-query
upstream/downstream dependency chain that can run on one worker, plus the soft
headroom (`hard - soft` should be at least that dependency depth); otherwise
younger queries occupying soft can leave the oldest query without enough room
and it fails fast instead of hanging until timeout. `Worker::admission_stats()`
reports `active_tasks`, `queued_tasks`, `peak_active_tasks`, and `rejected_total`
for tuning.

When a `MemoryStatusMonitor` is attached, admission also requires the monitor's
state to be `Normal`. `WorkerAdmissionController::try_new` rejects an
`admission_wait_timeout` that does not exceed the monitor's recovery bound
(`cooldown + 2 * sample_interval`), because a queued request must be able to
outlast the cooldown and sampling delay. Call `MemoryStatusMonitor::start()` so
the monitor publishes recovery updates and wakes queued requests; without it,
memory waiters cannot observe recovery. A task that has already started may be
re-admitted without rechecking memory so it can drain buffered output, while new
tasks continue to wait for memory recovery.

### Avoiding admission deadlocks

Admission slots cover the full lifetime of a task's streams. RAII reservation and
partition-stream guards release capacity on end-of-stream, stream error, early
drop, or coordinator-channel teardown. A rejected slot is kept until channel
cleanup so an old reservation cannot later roll back a replacement slot.

The oldest query (ordered by the coordinator-assigned `query_seq`) may use the
`(soft, hard]` headroom. Non-oldest queries wait at soft, so downstream tasks of
many younger queries cannot fill the hard limit while their own upstream tasks
wait behind them. If the oldest query reaches hard, it fails fast with
`Overloaded`; it does not wait for `admission_wait_timeout`. Queued requests are
served by query priority and FIFO within a query, and newly arriving requests or
sampling requests cannot bypass existing waiters.

Sampling is speculative and never exceeds soft. When no sampling slot is
available, the sampler is deferred and its input runs only when a real
`ExecuteTask` is admitted. Deferred samples are reported as unknown runtime
statistics rather than empty stages; see
[Worker admission and sampling](../advanced/08-adaptive-query-execution.md#worker-admission-and-sampling).

Memory waiters use the recovery-bound configuration described above, and an
already-started task can drain its own buffered output without being blocked by
its memory check. These mechanisms avoid hold-and-wait stalls; they are not
gang scheduling. If the oldest query's same-worker dependency depth exceeds the
hard limit (or `hard - soft` is smaller than that depth), it fails fast with
`Overloaded` instead of hanging until timeout.

## Worker errors

Worker failures are returned to the coordinator as `DataFusionError`s. To preserve
a gRPC error's classification across workers, put a `tonic::Status` directly in
`DataFusionError::External`:

```rust
let error = DataFusionError::External(Box::new(tonic::Status::unavailable(
    "data source temporarily unavailable",
)));
```

The coordinator can downcast the external error back to `tonic::Status` and read
its code, message, binary details, and metadata:

```rust
if let DataFusionError::External(external) = error.find_root()
    && let Some(status) = external.downcast_ref::<tonic::Status>()
{
    let code = status.code();
}
```

Use the status's details or metadata to carry application-specific information.
Other external error types, including application error wrappers around a status,
are returned as generic errors containing their display message. A status's
`source()` chain is not serialized.

## Spawning strategies

Because a worker is just a Tonic service, you have some freedom in where it runs.

**A dedicated process.** The examples above — a standalone binary that serves
only the worker. Simplest to operate and to scale on its own.

**Alongside an existing gRPC service.** If you already run a Tonic server, add the
worker as one more service on the same server and port:

```rust
Server::builder()
    .add_service(MyServiceServer::new(my_service))
+   .add_service(worker.into_worker_server())
    .serve(addr)
    .await?;
```

**On its own port inside an existing service.** To keep the worker isolated from
your app's main endpoint — separate port, separate lifecycle — spawn a second
server in the same process. Co-locating it inside a DataFusion-based service also
lets the worker share resources with your app, such as the same `RuntimeEnv` and
object-store registrations (pass them via `Worker::from_session_builder` /
`with_runtime_env`).

## Going further

A few more worker capabilities have their own pages:

- [Worker plan rewrite handlers](../advanced/03-plan-hooks.md) — run worker-local rewrites on each decoded plan
  before it executes.
- [Task finished handlers](../advanced/03-plan-hooks.md#task-finished-handlers) — observe how
  each task ended and report task-scoped metrics.
- [Worker versioning](../advanced/07-worker-versioning.md) — tag workers with a version and
  route queries only to compatible workers during rolling deployments.
- [Propagating config extensions](../advanced/02-config-extensions.md) — make your custom
  `ConfigExtension`s readable on every worker.
- [Passthrough headers](../advanced/01-passthrough-headers.md) — forward arbitrary request
  headers across worker hops.
