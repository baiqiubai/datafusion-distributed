use crate::ExecuteTaskRequest;
use crate::common::catch_panic_stream;
use crate::worker::worker_service::Worker;
use datafusion::common::exec_datafusion_err;
use datafusion::common::{Result, exec_err};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use std::sync::Arc;
use std::time::Duration;

const WAIT_PLAN_TIMEOUT_SECS: u64 = 10;

/// Builds several per-partition streams by retrieving the appropriate entry from [TaskDataEntries]
/// based on the task key extracted from [ExecuteTaskRequest].
///
/// This method is async mainly for the key retrieval operation from [TaskDataEntries], but it does
/// not start polling any stream, it just instantiates them.
impl Worker {
    pub async fn execute_task(
        &self,
        request: ExecuteTaskRequest,
    ) -> Result<(Vec<SendableRecordBatchStream>, Arc<TaskContext>)> {
        let entry = self
            .task_data_entries
            .get_with(request.task_key, async { Default::default() })
            .await;

        // Other request is responsible for writing the plan that belongs to this TaskKey, so
        // we'll resolve immediately if it was already there, or wait until it's ready.
        let task_data = entry
            .read(Duration::from_secs(WAIT_PLAN_TIMEOUT_SECS))
            .await
            .map_err(|e| exec_datafusion_err!("Worker::execute_task timed-out while waiting for the plan to be set by the coordinator. ({e})"))?
            .map_err(DataFusionError::Shared)?;
        let plan = task_data.plan(request.producer_head)?;
        let outcome_tracker = task_data.outcome_tracker;
        let task_ctx = task_data.task_ctx;
        let query_seq = task_data.query_seq;
        let partition_count = plan.properties().partitioning.partition_count();

        // Execute all the requested partitions at once, and collect all the streams so that they
        // can be merged into a single one at the end of this function.
        let start = request.target_partition_start;
        let end = request.target_partition_end;
        if start > end || end > partition_count {
            return exec_err!(
                "Invalid partition range {start}..{end}, partition_count={partition_count}"
            );
        }
        if start == end {
            return Ok((Vec::new(), task_ctx));
        }
        let n_streams = end - start;
        let mut reservation = match &self.admission {
            Some(controller) => Some(
                controller
                    .acquire(
                        request.task_key,
                        query_seq,
                        Arc::clone(&outcome_tracker),
                        partition_count,
                        n_streams,
                    )
                    .await?,
            ),
            None => None,
        };
        task_data.task_data_metrics.mark_execution_started_once();
        let mut streams = Vec::with_capacity(n_streams);
        for partition in start..end {
            if reservation.is_some() && outcome_tracker.is_closed() {
                return exec_err!("worker task {:?} closed during setup", request.task_key);
            }

            // Catch panics inside the tracker so that they are recorded as the task's failure,
            // and so that a panic fails the query with an error whichever caller polls the stream.
            let stream = plan
                .execute(partition, Arc::clone(&task_ctx))
                .map_err(|err| outcome_tracker.record_error(err))?;
            let guard = match &mut reservation {
                Some(reservation) => Some(reservation.take_stream().ok_or_else(|| {
                    outcome_tracker
                        .record_error(exec_datafusion_err!("stream reservation exhausted"))
                })?),
                None => None,
            };
            let stream = outcome_tracker.track(partition, catch_panic_stream(stream), guard);
            let stream_schema = plan.schema();

            streams.push(Box::pin(RecordBatchStreamAdapter::new(stream_schema, stream)) as _);
        }
        Ok((streams, task_ctx))
    }
}
