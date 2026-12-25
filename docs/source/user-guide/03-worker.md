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

Admission uses two worker-wide limits over active `TaskKey`s:

- `soft_max_active_tasks` (`soft`) is the normal admission threshold.
- `hard_max_active_tasks` (`hard`) is the absolute ceiling.

When both limits are enabled, admission behaves as follows:

| Current active TaskKeys | Non-oldest query | Oldest query |
|---|---|---|
| `active < soft` | Admit | Admit |
| `soft <= active < hard` | Wait | Admit (uses reserved headroom) |
| `active >= hard` | Wait | `Overloaded` (fail fast) |

The region `(soft, hard]` is reserved for the oldest query. It gives that
query's upstream and downstream tasks room to progress while other queries are
held back at `soft`.

#### Example: a downstream task needs an upstream task on the same worker

Suppose `soft=1`, `hard=2`, Q1 is the oldest query, and Q2 is a younger query.

```text
Q1 has two tasks on this worker:
  A = upstream task
  B = downstream task whose stream pulls input from A

1. B is admitted.
   active = 1  (reached soft)

2. B's stream requests A on the same worker.
   A belongs to Q1, which is the oldest query, so A may exceed soft.
   A is admitted: active = 2 (reached hard).

3. A produces rows -> B consumes them.
   A and B finish, releasing both slots: active = 0.

4. While active=1 or active=2, a request from Q2 arrives:
   Q2 is not the oldest query and active >= soft -> Q2 waits.
   Q2 cannot take the slot reserved for Q1.

5. Separate case: if active=2 and Q1 requests a third task C,
   the hard limit is reached -> Q1 receives Overloaded immediately
   instead of waiting in the admission queue until timeout.
```

The key point is step 2: B can hold a slot while waiting for A, and A can still
be admitted because Q1 is the oldest query and may use the reserved
`(soft, hard]` headroom.

#### Why `hard` fail-fast alone is not enough

`hard` fail-fast and the reserved `(soft, hard]` headroom serve different
purposes:

- **`hard` fail-fast prevents an indefinite hang.** If the oldest query reaches
  `hard` and still needs another slot, it fails immediately with `Overloaded`
  instead of waiting until timeout. Its slots are released and the system keeps
  making progress, but that query fails.
- **`soft` plus oldest-query priority lets the query make progress instead of
  failing.** Without `soft`, younger queries could occupy every slot up to
  `hard` with their own downstream tasks. The oldest query's upstream task would
  then arrive at `active == hard` and fail with `Overloaded` because of
  unrelated younger work. `soft` stops younger queries from consuming the
  reserved headroom:

  ```text
  Without soft reservation:
    younger queries fill active up to hard
    oldest query's upstream task arrives -> active == hard -> Overloaded
    (no hang, but the oldest query fails)

  With soft reservation:
    younger queries stop at soft
    oldest query's upstream task uses (soft, hard] -> admitted -> completes
  ```

The worker orders queries by `(query_seq, query_id)`: `query_seq` is the
coordinator-assigned creation order and selects the oldest query; `query_id` is
only the deterministic tie breaker. The oldest query gets priority access to the
reserved headroom and to queued admission, while `hard` fail-fast remains the
last-resort bound when the dependency depth cannot fit even in the reserved
space.

#### How the design breaks the cycle

1. **Query ordering.** The coordinator assigns a monotonically increasing
   `query_seq` to every query, shared by all of its stages and tasks. The worker
   orders queries by `(query_seq, query_id)`. Tasks of the oldest query may use
   `(soft, hard]`; younger queries stop at `soft`.

2. **Priority queueing.** Requests that must wait are queued by query priority,
   with FIFO ordering within one query. A newly arriving request cannot jump
   ahead of an existing waiter, and sampling cannot bypass a non-empty waiting
   queue.

3. **Fail fast at hard.** The oldest query only waits below `hard`. When
   `active == hard`, it receives `Overloaded` immediately instead of waiting for
   `admission_wait_timeout`; its failed tasks release their slots and queued
   requests are woken in priority order.

4. **Sizing the headroom.** `hard - soft` should cover the deepest same-worker
   upstream/downstream dependency chain of the oldest query. If that chain is
   deeper than `hard`, or `hard - soft` is smaller than the chain depth while
   younger queries occupy `soft`, the oldest query fails fast with `Overloaded`.
   This is not gang scheduling; limits that are too small produce a fast failure
   rather than a hang.

5. **Speculative sampling stays below soft.** Sampling never uses the reserved
   `(soft, hard]` headroom and is not allowed to bypass waiters. If no sampling
   slot is available, sampling is deferred and its input runs only when a real
   `ExecuteTask` is admitted. Deferred samples are reported as unknown runtime
   statistics rather than empty stages, so dynamic planning does not collapse the
   stage to one task.

Slot lifetime guards and memory admission provide additional progress safety:
RAII reservation and partition-stream guards release each slot on end-of-stream,
stream error, early drop, or coordinator-channel teardown; rejected slots remain
until channel cleanup so stale reservations cannot roll back replacement slots.
Memory waiters require `admission_wait_timeout > cooldown + 2 * sample_interval`,
and an already-started task may skip the memory check when re-admitted so its own
buffered output can be drained. Ordinary queued requests can still time out
under sustained memory pressure or when the hard limit stays saturated.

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
