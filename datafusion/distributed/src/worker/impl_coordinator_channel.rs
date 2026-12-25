use crate::common::TreeNodeExt;
#[cfg(feature = "integration")]
use crate::common::on_drop_stream;
use crate::dynamic_filtering::{
    apply_dynamic_filter_update, discover_dynamic_filter_consumers,
    discover_dynamic_filter_producers,
};
use crate::events::{TaskFinishedHandlers, WorkerPlanRewriteEvent, WorkerPlanRewriteHandlers};
use crate::execution_plans::SamplerExec;
use crate::metrics::aggregate_by_name;
use crate::protocol::LocalWorkerContext;
use crate::work_unit_feed::{RemoteWorkUnitFeedRegistry, set_work_unit_received_time};
use crate::worker::task_data::TaskDataMetrics;
use crate::{
    CoordinatorToWorkerMsg, DistributedConfig, DistributedExt, DistributedTaskContext,
    MaybeEncoded, ProducedDynamicFilter, SetPlanRequest, TaskCompletedDynamicFilters, TaskData,
    TaskDynamicFilter, TaskMetrics, Worker, WorkerQueryContext, WorkerToCoordinatorMsg,
};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{
    DataFusionError, HashMap, HashSet, Result, exec_datafusion_err, internal_datafusion_err,
};
use datafusion::execution::{SessionStateBuilder, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionConfig;
use futures::stream::{BoxStream, FuturesUnordered, select_all};
use futures::{FutureExt, StreamExt, TryStreamExt};
use http::HeaderMap;
#[cfg(feature = "integration")]
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};
use tokio::sync::mpsc::channel;
use tokio::sync::{oneshot, watch};
use tokio_stream::wrappers::ReceiverStream;

/// Return value of the [Worker::coordinator_channel] method.
pub struct CoordinatorChannelResult {
    /// The DataFusion's [TaskContext] built by the session builder provided in
    /// [Worker::from_session_builder]. This [TaskContext] will contain all the user-provided
    /// extensions plus the ones provided by this project.
    pub task_ctx: Arc<TaskContext>,
    /// The stream that carries messages flowing from a remote worker to the coordinator.
    pub stream: BoxStream<'static, Result<WorkerToCoordinatorMsg>>,
}

impl Worker {
    pub async fn coordinator_channel(
        &self,
        headers: HeaderMap,
        request: SetPlanRequest,
        stream: BoxStream<'static, Result<CoordinatorToWorkerMsg>>,
    ) -> Result<CoordinatorChannelResult> {
        let key = request.task_key;

        let entry = self
            .task_data_entries
            .get_with(key, async { Default::default() })
            .await;

        let mut remote_work_unit_feed_registry = RemoteWorkUnitFeedRegistry::default();
        for decl in request.work_unit_feed_declarations {
            remote_work_unit_feed_registry.add(decl.id, decl.partitions);
        }

        let (metrics_tx, metrics_rx) = oneshot::channel();
        let (dynamic_filters_tx, dynamic_filters_rx) = oneshot::channel();
        let (worker_error_tx, worker_error_rx) = channel(1);

        let task_data = || async {
            let mut cfg = SessionConfig::default()
                .with_extension(Arc::new(remote_work_unit_feed_registry.receivers))
                .with_extension(Arc::new(DistributedTaskContext {
                    task_index: request.task_key.task_number,
                    task_count: request.task_count,
                }))
                .with_extension(Arc::new(LocalWorkerContext {
                    local_worker: self.clone(),
                    self_url: request.target_worker_url,
                }))
                .with_distributed_option_extension_from_headers::<DistributedConfig>(&headers)?;

            let d_cfg = DistributedConfig::from_config_options(cfg.options())?;
            let shuffle_batch_size = d_cfg.shuffle_batch_size;
            let collect_metrics = d_cfg.collect_metrics;
            let collect_dynamic_filters = d_cfg.collect_dynamic_filters;
            if shuffle_batch_size != 0 {
                cfg = cfg.with_batch_size(shuffle_batch_size);
            }

            let session_state = self
                .session_builder
                .build_session_state(WorkerQueryContext {
                    builder: SessionStateBuilder::new()
                        .with_default_features()
                        .with_config(cfg)
                        .with_runtime_env(Arc::clone(&self.runtime)),
                    headers,
                })
                .await?;

            let task_ctx = session_state.task_ctx();
            let plan = request.plan.decode(&task_ctx)?;

            let ev = WorkerPlanRewriteEvent {
                plan,
                session_config: session_state.config(),
            };
            let plan = WorkerPlanRewriteHandlers::handle(ev).await?.plan;

            // Initialize partition count to the number of partitions in the stage
            Ok::<_, DataFusionError>(TaskData {
                base_plan: plan,
                final_plan: Arc::new(OnceLock::new()),
                task_ctx,
                metrics_tx: match collect_metrics {
                    true => Arc::new(std::sync::Mutex::new(Some(metrics_tx))),
                    false => Arc::new(std::sync::Mutex::new(None)),
                },
                completed_dynamic_filters_tx: match collect_dynamic_filters {
                    true => Arc::new(std::sync::Mutex::new(Some(dynamic_filters_tx))),
                    false => Arc::new(std::sync::Mutex::new(None)),
                },
                task_data_metrics: Arc::new(TaskDataMetrics::new(request.query_start_time_ns)),
                outcome_tracker: Default::default(),
                query_seq: request.query_seq,
            })
        };

        let task_data_result = task_data().await.map_err(Arc::new);

        entry
            .write(task_data_result.clone())
            .map_err(|e| exec_datafusion_err!("{e}"))?;

        let task_data = task_data_result.map_err(DataFusionError::Shared)?;
        // Tie cleanup to this setup's tracker. A previous coordinator channel
        // ending late cannot retire a replacement that reused the same key.
        let admission_guard = self
            .admission
            .as_ref()
            .map(|controller| controller.watch_task(key, &task_data.outcome_tracker));
        let admission = self.admission.clone();
        let mut sampler_gate = SamplerExec::gate_for_first_sampler(
            Arc::clone(&task_data.base_plan),
            Arc::clone(&task_data.task_ctx),
            admission.clone().map(|controller| {
                let tracker = Arc::clone(&task_data.outcome_tracker);
                let errors = worker_error_tx.clone();
                Arc::new(move |err| {
                    // The coordinator may never request this failed sampler's output.
                    let err = Arc::new(err);
                    let recorded = tracker.record_error(DataFusionError::Shared(Arc::clone(&err)));
                    controller.remove_task(key, &tracker);
                    let _ = errors.try_send(recorded);
                    DataFusionError::Shared(err)
                }) as _
            }),
        )?;
        let load_info_rxs = sampler_gate.take_receivers();

        let dynamic_filter_remote_producer_ids: HashSet<_> = request
            .dynamic_filter_remote_producer_ids
            .iter()
            .copied()
            .collect();
        let producer_filters = discover_dynamic_filter_producers(&task_data.base_plan)?
            .into_iter()
            .filter(|producer| dynamic_filter_remote_producer_ids.contains(&producer.id));
        let dynamic_filter_consumers: HashMap<_, _> =
            discover_dynamic_filter_consumers(&task_data.base_plan)?
                .into_iter()
                .map(|consumer| (consumer.id, consumer))
                .collect();
        let (producer_cancel_tx, producer_cancel_rx) = watch::channel(false);

        // Continue reading remaining messages (work unit feed data) in the background.
        let mut work_unit_senders = Some(remote_work_unit_feed_registry.senders);
        let task_data_entries = Arc::clone(&self.task_data_entries);
        let dynamic_filter_task_ctx = Arc::clone(&task_data.task_ctx);
        let task_finished_task_ctx = Arc::clone(&task_data.task_ctx);
        let d_cfg = DistributedConfig::from_session_config(task_data.task_ctx.session_config())?;
        let aggregate_metrics = d_cfg.aggregate_metrics_on_workers_before_collection;

        // This tokio task takes ownership of the final-report senders that keep the
        // worker->coordinator stream alive. As soon as this task ends, the runtime metrics and
        // final dynamic filters are sent back and the worker->coordinator stream ends. The flow
        // is the following:
        // 1. The query ends normally, as all Arrow RecordBatches are already streamed.
        // 2. In DistributedExec::execute(), the end query guard is dropped.
        // 3. The query's cancellation token ends the coordinator->worker stream, regardless
        //    of any senders retained by the dynamic filter registry.
        // 4. The coordinator->worker channel EOS is received by this same function, ending the
        //    while loop inside this `tokio::spawn` below.
        // 5. The metrics and final dynamic filters are sent back in the worker->coordinator
        //    channel, and then that channel is closed.
        #[allow(clippy::disallowed_methods)]
        tokio::spawn(async move {
            let mut stream = stream.map_ok(set_work_unit_received_time);
            while let Some(Ok(msg)) = stream.next().await {
                match msg {
                    CoordinatorToWorkerMsg::WorkUnitBatch(work_unit_batch) => {
                        let Some(work_unit_senders) = work_unit_senders.as_mut() else {
                            continue;
                        };
                        for wu in work_unit_batch.batch {
                            let id = wu.id;
                            let partition = wu.partition;
                            let Some(tx) = work_unit_senders.get(&(wu.id, partition)) else {
                                continue;
                            };
                            if tx.send(Ok(wu)).is_err() {
                                // Channel closed, this sender needs to be dropped, as none will ever
                                // be listening on the other side.
                                work_unit_senders.remove(&(id, partition));
                                continue;
                            }
                        }
                    }
                    CoordinatorToWorkerMsg::WorkUnitEos => {
                        // No further work unit message will be received here, so drop all the
                        // sender sides so that receiver sides see an EOS upon draining the
                        // remaining messages.
                        //
                        // The [WorkUnitEos] message just applies work units, and it's not a global
                        // EOS signal for the coordinator->worker stream, as there might be more
                        // messages of different nature in that stream.
                        let _ = work_unit_senders.take();
                    }
                    CoordinatorToWorkerMsg::KickOffSampling => {
                        sampler_gate.kick_off(|| {
                            admission.as_ref().is_none_or(|controller| {
                                controller.try_acquire_sampling(
                                    key,
                                    task_data.query_seq,
                                    &task_data.outcome_tracker,
                                )
                            })
                        });
                    }
                    CoordinatorToWorkerMsg::ApplyDynamicFilter(filter) => {
                        let result = dynamic_filter_consumers
                            .get(&filter.expression_id)
                            .ok_or_else(|| {
                                internal_datafusion_err!(
                                    "received dynamic filter update for unknown consumer {}",
                                    filter.expression_id
                                )
                            })
                            .and_then(|consumer| {
                                apply_dynamic_filter_update(
                                    &consumer.expression,
                                    &filter.expression,
                                    filter.producer_schema.as_ref(),
                                    &dynamic_filter_task_ctx,
                                )
                            });
                        if let Err(error) = result {
                            let _ = worker_error_tx.try_send(error);
                            // Continue to read messages. Let the coordinator handle the error
                            // sent on the channel and gracefully terminate the worker.impl
                            continue;
                        }
                    }
                }
            }

            // Reject new requests and wake queued readers before final reporting.
            // Existing streams retain their slot until their last guard drops.
            drop(admission_guard);

            // Cancel any dynamic filter producer streams that did not complete for any reason.
            // It's expected that dynamic filters should complete and send their updates before
            // task execution ends.
            producer_cancel_tx.send_replace(true);

            // Send metrics and completed dynamic filters if enabled.

            let metrics_tx = task_data.metrics_tx.lock().unwrap().take();
            let dynamic_filters_tx = task_data
                .completed_dynamic_filters_tx
                .lock()
                .unwrap()
                .take();
            if let Some(Ok(plan)) = task_data.final_plan.get() {
                let d_ctx = DistributedTaskContext {
                    task_index: key.task_number,
                    task_count: request.task_count,
                };
                let task_data_metrics = &task_data.task_data_metrics;
                task_data_metrics.mark_execution_finished();
                let outcome = task_data
                    .outcome_tracker
                    .outcome(plan.properties().partitioning.partition_count());
                let task_finished_metrics = TaskFinishedHandlers::handle(
                    plan,
                    key,
                    d_ctx,
                    task_finished_task_ctx.session_config(),
                    outcome,
                );
                if let Some(metrics_tx) = metrics_tx {
                    let mut pre_order_plan_metrics = vec![];
                    let _ = plan.apply_with_dt_ctx(d_ctx, |node, _| {
                        let metrics = node.metrics().unwrap_or_default();
                        pre_order_plan_metrics.push(match aggregate_metrics {
                            true => aggregate_by_name(&metrics),
                            false => metrics,
                        });
                        Ok(TreeNodeRecursion::Continue)
                    });

                    let mut task_metrics = task_data_metrics.to_metrics_set();
                    task_metrics.extend(task_finished_metrics);

                    // Ignore send errors — the coordinator channel may have been dropped (e.g. query cancelled).
                    let _ = metrics_tx.send(TaskMetrics {
                        pre_order_plan_metrics,
                        task_metrics,
                    });
                }
                if let Some(dynamic_filters_tx) = dynamic_filters_tx {
                    // TODO(#686): handle error
                    let dynamic_filters =
                        build_task_completed_dynamic_filters(plan).unwrap_or_default();
                    let _ = dynamic_filters_tx.send(dynamic_filters);
                }
            }
            // A terminal error releases cached resources even if the slot remains cached.
            // Empty means setup is pending: readers would wait and writers could refill it.
            // Match this setup so an older channel cannot finalize its replacement.
            if entry.seal_with_value_if(
                |current| {
                    current.as_ref().is_ok_and(|current| {
                        // Each setup creates a fresh final_plan Arc; its TaskData clones share it.
                        Arc::ptr_eq(&current.final_plan, &task_data.final_plan)
                    })
                },
                Err(Arc::new(exec_datafusion_err!(
                    "Coordinator channel closed for task {key:?}"
                ))),
            ) {
                task_data_entries.invalidate(&key).await;
            }
        });

        let load_info_stream = FuturesUnordered::from_iter(load_info_rxs)
            .filter_map(async |load_info_or_channel_dropped| {
                // This error can only happen if the LoadInfo sender was dropped, which is fine.
                let load_info = load_info_or_channel_dropped.ok()?;
                Some(WorkerToCoordinatorMsg::LoadInfo(load_info))
            })
            .chain(futures::stream::once(async move {
                WorkerToCoordinatorMsg::LoadInfoEos
            }));

        // Stream back metrics when the coordinator channel reaches EOS. At that point the
        // coordinator has closed the query-scoped request stream, so any remaining task state can
        // be finalized even if some partition streams were not dropped through the normal path.
        let metrics_stream = metrics_rx.into_stream();
        let metrics_stream = metrics_stream.filter_map(async |task_metrics_or_channel_dropped| {
            let task_metrics = task_metrics_or_channel_dropped.ok()?;
            Some(WorkerToCoordinatorMsg::TaskMetrics(task_metrics))
        });

        let dynamic_filters_stream = dynamic_filters_rx.into_stream().filter_map(
            async |dynamic_filters_or_channel_dropped| {
                let dynamic_filters = dynamic_filters_or_channel_dropped.ok()?;
                Some(WorkerToCoordinatorMsg::TaskCompletedDynamicFilters(
                    dynamic_filters,
                ))
            },
        );

        let produced_dynamic_filters_stream =
            select_all(producer_filters.into_iter().map(|producer| {
                produced_dynamic_filter_stream(
                    producer.id,
                    producer.expression,
                    producer_cancel_rx.clone(),
                )
            }));

        let worker_error_stream = ReceiverStream::new(worker_error_rx);

        let stream = select_all([
            produced_dynamic_filters_stream.map(Ok).boxed(),
            load_info_stream.map(Ok).boxed(),
            metrics_stream.map(Ok).boxed(),
            dynamic_filters_stream.map(Ok).boxed(),
            worker_error_stream.map(Err).boxed(),
        ])
        .boxed();

        #[cfg(feature = "integration")]
        let stream = self.track_worker_to_coordinator_stream(stream);

        Ok(CoordinatorChannelResult {
            task_ctx: Arc::clone(&task_data.task_ctx),
            stream,
        })
    }

    #[cfg(feature = "integration")]
    fn track_worker_to_coordinator_stream(
        &self,
        stream: BoxStream<'static, Result<WorkerToCoordinatorMsg>>,
    ) -> BoxStream<'static, Result<WorkerToCoordinatorMsg>> {
        self.coordinator_channels_running
            .fetch_add(1, Ordering::SeqCst);
        let channels_running = Arc::clone(&self.coordinator_channels_running);
        on_drop_stream(stream, move || {
            channels_running.fetch_sub(1, Ordering::SeqCst);
        })
        .boxed()
    }
}

/// Streams updates from one dynamic-filter producer until it completes or cancellation is detected.
fn produced_dynamic_filter_stream(
    expression_id: u64,
    expression: Arc<dyn PhysicalExpr>,
    cancel_rx: watch::Receiver<bool>,
) -> BoxStream<'static, WorkerToCoordinatorMsg> {
    futures::stream::unfold(Some((expression, cancel_rx)), move |state| async move {
        let (expression, mut cancel_rx) = state?;
        let dynamic_filter = expression
            .downcast_ref::<DynamicFilterPhysicalExpr>()
            .expect("producer discovery returns DynamicFilterPhysicalExpr");

        // `wait_update()` uses a Tokio watch channel, so multiple generations can
        // are natively "deduped" into just one update. This helps avoid too many
        // update messages. If this becomes an issue, we can introduce an artificial
        // backoff.
        let completed = tokio::select! {
            _ = dynamic_filter.wait_update() => false,
            _ = dynamic_filter.wait_complete() => true,
            _ = cancel_rx.wait_for(|cancelled| *cancelled) => return None,
        };
        let message =
            WorkerToCoordinatorMsg::ProducedDynamicFilter(Box::new(ProducedDynamicFilter {
                expression_id,
                expression: MaybeEncoded::Decoded(Arc::clone(&expression)),
            }));
        let next = (!completed).then_some((expression, cancel_rx));
        Some((message, next))
    })
    .boxed()
}

/// Finds all consumed dynamic filters for the completed task report.
///
/// Note that it's possible that a dynamic filter is consumed by the leaf, updated by
/// the producer, then read here, meaning the observed dynamic filter was not
/// necessarily the one applied. This may happen in upstream datafusion as well.
/// Generally this happens because dynamic filter updates happen asynchronously to execution,
/// meaning consumers do not necessarily have to wait for dynamic filters to update / complete
/// before executing.
fn build_task_completed_dynamic_filters(
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<TaskCompletedDynamicFilters> {
    let mut filters = vec![];
    for consumer in discover_dynamic_filter_consumers(plan)? {
        // Generation numbers start at 1. Avoid sending any empty filters.
        if consumer.expression.snapshot_generation() <= 1 {
            continue;
        }
        filters.push(TaskDynamicFilter {
            expression_id: consumer.id,
            expression: MaybeEncoded::Decoded(consumer.expression),
        });
    }
    Ok(TaskCompletedDynamicFilters { filters })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::mock_exec::MockExec;
    use crate::{
        ExecuteTaskRequest, MemoryMonitorConfig, MemoryStatusMonitor, ProducerHead, TaskKey,
        WorkerAdmissionConfig, WorkerAdmissionController,
    };
    use datafusion::arrow::datatypes::{Schema, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
    use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::{DisplayAs, DisplayFormatType, PlanProperties};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use url::Url;
    use uuid::Uuid;

    #[tokio::test]
    async fn sampling_transfers_one_slot_to_execution_under_memory_pressure() -> Result<()> {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let memory = MemoryConsumer::new("pressure").register(&pool);
        let monitor = MemoryStatusMonitor::new(
            pool,
            100,
            Duration::from_millis(10),
            MemoryMonitorConfig {
                cooldown: Duration::from_millis(10),
                ..Default::default()
            },
        );
        let controller = WorkerAdmissionController::new(monitor, admission_config(0, 1, 0));
        let worker = Worker::default().with_admission_controller(controller.clone());
        let request = sampling_plan(0);
        let key = request.task_key;
        let (control, incoming) = channel(2);
        let mut response = worker
            .coordinator_channel(
                HeaderMap::new(),
                request,
                ReceiverStream::new(incoming).boxed(),
            )
            .await?;
        assert_eq!(controller.stats().active_tasks, 0);
        control
            .send(Ok(CoordinatorToWorkerMsg::KickOffSampling))
            .await
            .unwrap();
        assert!(matches!(
            response.stream.try_next().await?,
            Some(WorkerToCoordinatorMsg::LoadInfo(_))
        ));
        assert_eq!(controller.stats().active_tasks, 1);

        // Cached input must remain consumable even after crossing the threshold.
        memory.try_grow(85)?;
        let (mut outputs, _) = worker.execute_task(execute_request(key)).await?;
        assert_eq!(controller.stats().active_tasks, 1);
        let batches = outputs.remove(0).try_collect::<Vec<_>>().await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        let stats = controller.stats();
        assert_eq!(stats.active_tasks, 0);
        assert_eq!(stats.queued_tasks, 0);
        assert_eq!(stats.rejected_total, 0);
        assert_eq!(stats.peak_active_tasks, 1);
        Ok(())
    }

    #[tokio::test]
    async fn sampling_defers_at_soft_limit_but_execution_can_use_headroom() -> Result<()> {
        let controller = WorkerAdmissionController::new(None, admission_config(1, 2, 256));
        let worker = Worker::default().with_admission_controller(controller.clone());
        let (first, incoming) = channel(1);
        let mut held = worker
            .coordinator_channel(
                HeaderMap::new(),
                sampling_plan(0),
                ReceiverStream::new(incoming).boxed(),
            )
            .await?;
        first
            .send(Ok(CoordinatorToWorkerMsg::KickOffSampling))
            .await
            .unwrap();
        assert!(matches!(
            held.stream.try_next().await?,
            Some(WorkerToCoordinatorMsg::LoadInfo(_))
        ));
        let request = sampling_plan(1);
        let key = request.task_key;
        let (second, incoming) = channel(1);
        let mut deferred = worker
            .coordinator_channel(
                HeaderMap::new(),
                request,
                ReceiverStream::new(incoming).boxed(),
            )
            .await?;
        second
            .send(Ok(CoordinatorToWorkerMsg::KickOffSampling))
            .await
            .unwrap();
        let vote = tokio::time::timeout(Duration::from_secs(2), deferred.stream.try_next())
            .await
            .expect("sampling blocked planning")?;
        assert!(matches!(vote, Some(WorkerToCoordinatorMsg::LoadInfoEos)));
        assert_eq!(controller.stats().queued_tasks, 0);
        assert_eq!(controller.stats().active_tasks, 1);
        // Both tasks belong to the oldest query. Only execution may exceed soft.
        let (mut outputs, _) = worker.execute_task(execute_request(key)).await?;
        assert_eq!(controller.stats().active_tasks, 2);
        let batches = outputs.remove(0).try_collect::<Vec<_>>().await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(controller.stats().active_tasks, 1);
        drop(first);
        Ok(())
    }

    #[tokio::test]
    async fn sampling_failure_releases_slot_before_execute_task() -> Result<()> {
        let controller = WorkerAdmissionController::new(None, admission_config(0, 1, 256));
        let worker = Worker::default().with_admission_controller(controller.clone());
        let mut request = sampling_plan(0);
        // The inner sampler has no gate and fails synchronously on execute.
        let MaybeEncoded::Decoded(inner) = request.plan else {
            unreachable!()
        };
        request.plan = MaybeEncoded::Decoded(Arc::new(SamplerExec::new(inner)));
        let (control, incoming) = channel(1);
        let mut response = worker
            .coordinator_channel(
                HeaderMap::new(),
                request,
                ReceiverStream::new(incoming).boxed(),
            )
            .await?;
        control
            .send(Ok(CoordinatorToWorkerMsg::KickOffSampling))
            .await
            .unwrap();
        let failed = tokio::time::timeout(Duration::from_secs(2), async {
            while response.stream.try_next().await?.is_some() {}
            Ok::<_, DataFusionError>(())
        })
        .await
        .expect("sampling error did not reach the coordinator");
        assert!(failed.is_err());
        let stats = controller.stats();
        assert_eq!(stats.active_tasks, 0);
        assert_eq!(stats.queued_tasks, 0);
        assert_eq!(stats.rejected_total, 0);
        assert_eq!(stats.peak_active_tasks, 1);
        Ok(())
    }

    #[tokio::test]
    async fn execute_task_blocks_second_task_until_first_stream_releases() -> Result<()> {
        let controller = WorkerAdmissionController::new(None, admission_config(1, 2, 3));
        let worker = Worker::default().with_admission_controller(controller.clone());
        let request_a = plain_plan(0);
        let key_a = request_a.task_key;
        let (control_a, incoming_a) = channel(1);
        let _response_a = worker
            .coordinator_channel(
                HeaderMap::new(),
                request_a,
                ReceiverStream::new(incoming_a).boxed(),
            )
            .await?;

        let execute_counts = Arc::new(vec![AtomicUsize::new(0)]);
        let plan_b: Arc<dyn ExecutionPlan> = Arc::new(
            MockExec::new(vec![], Arc::new(Schema::empty()))
                .with_use_task(false)
                .with_execute_counts(Arc::clone(&execute_counts)),
        );
        let mut request_b = plan_request(1, plan_b);
        request_b.task_key.query_id = Uuid::from_u128(2);
        request_b.query_seq = 2;
        let key_b = request_b.task_key;
        let (control_b, incoming_b) = channel(1);
        let _response_b = worker
            .coordinator_channel(
                HeaderMap::new(),
                request_b,
                ReceiverStream::new(incoming_b).boxed(),
            )
            .await?;

        let (outputs_a, _) = worker.execute_task(execute_request(key_a)).await?;
        assert_eq!(controller.stats().active_tasks, 1);
        assert_eq!(controller.stats().queued_tasks, 0);

        let mut execution_b = Box::pin(worker.execute_task(execute_request(key_b)));
        assert!(execution_b.as_mut().now_or_never().is_none());
        assert_eq!(controller.stats().active_tasks, 1);
        assert_eq!(controller.stats().queued_tasks, 1);
        assert_eq!(execute_counts[0].load(Ordering::SeqCst), 0);

        drop(outputs_a);
        let (outputs_b, _) = execution_b.now_or_never().unwrap()?;
        assert_eq!(execute_counts[0].load(Ordering::SeqCst), 1);
        assert_eq!(controller.stats().active_tasks, 1);
        assert_eq!(controller.stats().queued_tasks, 0);
        drop(outputs_b);
        let stats = controller.stats();
        assert_eq!(stats.active_tasks, 0);
        assert_eq!(stats.queued_tasks, 0);
        assert_eq!(stats.rejected_total, 0);
        assert_eq!(stats.peak_active_tasks, 1);
        drop(control_a);
        drop(control_b);
        Ok(())
    }

    #[tokio::test]
    async fn execute_task_waits_for_memory_recovery_under_live_pool_pressure() -> Result<()> {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let memory = MemoryConsumer::new("pressure").register(&pool);
        let monitor = MemoryStatusMonitor::new(
            pool,
            100,
            Duration::from_millis(10),
            MemoryMonitorConfig {
                cooldown: Duration::from_millis(10),
                pod_memory_limit_bytes: Some(u64::MAX),
                ..Default::default()
            },
        );
        let controller =
            WorkerAdmissionController::new(monitor.clone(), admission_config(0, 0, 256));
        let worker = Worker::default().with_admission_controller(controller.clone());
        let request = plain_plan(0);
        let key = request.task_key;
        let (control, incoming) = channel(1);
        let _response = worker
            .coordinator_channel(
                HeaderMap::new(),
                request,
                ReceiverStream::new(incoming).boxed(),
            )
            .await?;

        memory.try_grow(85)?;
        let mut execution = Box::pin(worker.execute_task(execute_request(key)));
        assert!(execution.as_mut().now_or_never().is_none());
        assert_eq!(controller.stats().active_tasks, 0);
        assert_eq!(controller.stats().queued_tasks, 1);

        memory.shrink(85);
        monitor.start()?;
        let (mut outputs, _) = tokio::time::timeout(Duration::from_secs(1), execution)
            .await
            .expect("memory recovery did not wake execute_task")?;
        assert_eq!(controller.stats().active_tasks, 1);
        assert_eq!(controller.stats().queued_tasks, 0);
        let batches = outputs.remove(0).try_collect::<Vec<_>>().await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        let stats = controller.stats();
        assert_eq!(stats.active_tasks, 0);
        assert_eq!(stats.queued_tasks, 0);
        assert_eq!(stats.rejected_total, 0);
        assert_eq!(stats.peak_active_tasks, 1);
        drop(control);
        Ok(())
    }

    #[tokio::test]
    async fn sampling_abstains_under_memory_pressure_and_runs_input_on_execute() -> Result<()> {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let memory = MemoryConsumer::new("pressure").register(&pool);
        let monitor = MemoryStatusMonitor::new(
            pool,
            100,
            Duration::from_millis(10),
            MemoryMonitorConfig {
                cooldown: Duration::from_millis(10),
                pod_memory_limit_bytes: Some(u64::MAX),
                ..Default::default()
            },
        );
        let controller = WorkerAdmissionController::new(monitor, admission_config(1, 2, 3));
        let worker = Worker::default().with_admission_controller(controller.clone());
        let request = sampling_plan(0);
        let key = request.task_key;
        let (control, incoming) = channel(1);
        let mut response = worker
            .coordinator_channel(
                HeaderMap::new(),
                request,
                ReceiverStream::new(incoming).boxed(),
            )
            .await?;

        memory.try_grow(85)?;
        control
            .send(Ok(CoordinatorToWorkerMsg::KickOffSampling))
            .await
            .unwrap();
        let vote = tokio::time::timeout(Duration::from_secs(2), response.stream.try_next())
            .await
            .expect("sampling abstention blocked planning")?;
        assert!(matches!(vote, Some(WorkerToCoordinatorMsg::LoadInfoEos)));
        assert_eq!(controller.stats().active_tasks, 0);
        assert_eq!(controller.stats().queued_tasks, 0);

        memory.shrink(85);
        let (mut outputs, _) = worker.execute_task(execute_request(key)).await?;
        assert_eq!(controller.stats().active_tasks, 1);
        let batches = outputs.remove(0).try_collect::<Vec<_>>().await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        let stats = controller.stats();
        assert_eq!(stats.active_tasks, 0);
        assert_eq!(stats.queued_tasks, 0);
        assert_eq!(stats.rejected_total, 0);
        assert_eq!(stats.peak_active_tasks, 1);
        drop(control);
        Ok(())
    }

    #[tokio::test]
    async fn channel_close_releases_unexecuted_sampling_slot() -> Result<()> {
        let controller = WorkerAdmissionController::new(None, admission_config(1, 2, 3));
        let worker = Worker::default().with_admission_controller(controller.clone());
        let request = sampling_plan(0);
        let (control, incoming) = channel(1);
        let mut response = worker
            .coordinator_channel(
                HeaderMap::new(),
                request,
                ReceiverStream::new(incoming).boxed(),
            )
            .await?;
        control
            .send(Ok(CoordinatorToWorkerMsg::KickOffSampling))
            .await
            .unwrap();
        assert!(matches!(
            response.stream.try_next().await?,
            Some(WorkerToCoordinatorMsg::LoadInfo(_))
        ));
        assert_eq!(controller.stats().active_tasks, 1);

        drop(control);
        tokio::time::timeout(Duration::from_secs(2), async {
            while controller.stats().active_tasks != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("sampling slot was not released on channel close");
        let stats = controller.stats();
        assert_eq!(stats.active_tasks, 0);
        assert_eq!(stats.queued_tasks, 0);
        assert_eq!(stats.rejected_total, 0);
        assert_eq!(stats.peak_active_tasks, 1);
        drop(response);
        Ok(())
    }

    #[tokio::test]
    async fn execute_task_rolls_back_reservation_when_plan_execute_fails() -> Result<()> {
        let controller = WorkerAdmissionController::new(None, admission_config(1, 2, 3));
        let worker = Worker::default().with_admission_controller(controller.clone());
        let plan: Arc<dyn ExecutionPlan> = Arc::new(FailingExecutePlan::new(3, 1));
        let request = plan_request(0, plan);
        let key = request.task_key;
        let (control, incoming) = channel(1);
        let _response = worker
            .coordinator_channel(
                HeaderMap::new(),
                request,
                ReceiverStream::new(incoming).boxed(),
            )
            .await?;

        let mut execute = execute_request(key);
        execute.target_partition_end = 3;
        let error = match worker.execute_task(execute).await {
            Ok(_) => panic!("failing partition execute must propagate"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("failed to execute"));
        let stats = controller.stats();
        assert_eq!(stats.active_tasks, 0);
        assert_eq!(stats.queued_tasks, 0);
        assert_eq!(stats.rejected_total, 0);
        assert_eq!(stats.peak_active_tasks, 1);
        drop(control);
        Ok(())
    }

    #[tokio::test]
    async fn execute_task_rejects_invalid_partition_ranges_before_admission() -> Result<()> {
        let controller = WorkerAdmissionController::new(None, admission_config(1, 2, 3));
        let worker = Worker::default().with_admission_controller(controller.clone());
        let request = plain_plan(0);
        let key = request.task_key;
        let (control, incoming) = channel(1);
        let _response = worker
            .coordinator_channel(
                HeaderMap::new(),
                request,
                ReceiverStream::new(incoming).boxed(),
            )
            .await?;

        for (start, end) in [(2, 1), (0, 2)] {
            let mut execute = execute_request(key);
            execute.target_partition_start = start;
            execute.target_partition_end = end;
            assert!(
                worker.execute_task(execute).await.is_err(),
                "partition range {start}..{end} must be rejected"
            );
            assert_eq!(controller.stats(), Default::default());
        }
        let mut empty = execute_request(key);
        empty.target_partition_start = 0;
        empty.target_partition_end = 0;
        let (outputs, _) = worker.execute_task(empty).await?;
        assert!(outputs.is_empty());
        assert_eq!(controller.stats(), Default::default());
        drop(control);
        Ok(())
    }

    #[tokio::test]
    async fn coordinator_eos_releases_unexecuted_task() -> Result<()> {
        let worker = Worker::default();
        let request = SetPlanRequest {
            task_key: TaskKey {
                query_id: Uuid::nil(),
                stage_id: 0,
                task_number: 0,
            },
            task_count: 1,
            plan: MaybeEncoded::Decoded(Arc::new(PlaceholderRowExec::new(Arc::new(
                Schema::empty(),
            )))),
            dynamic_filter_remote_producer_ids: vec![],
            work_unit_feed_declarations: vec![],
            target_worker_url: Url::parse("http://worker.test").unwrap(),
            query_start_time_ns: 0,
            query_seq: 1,
        };
        let (control, incoming) = channel(1);
        let response = worker
            .coordinator_channel(
                HeaderMap::new(),
                request,
                ReceiverStream::new(incoming).boxed(),
            )
            .await?;
        let context = Arc::downgrade(&response.task_ctx);
        drop(response.task_ctx);
        drop(control);

        // Bounds failures without delaying successful cleanup.
        tokio::time::timeout(Duration::from_secs(5), async {
            response.stream.try_for_each(|_| async { Ok(()) }).await?;
            while context.strong_count() != 0 {
                tokio::task::yield_now().await;
            }
            Ok(())
        })
        .await
        .expect("completed task retained its context without cache maintenance")
    }

    fn sampling_plan(task_number: usize) -> SetPlanRequest {
        let input = Arc::new(PlaceholderRowExec::new(Arc::new(Schema::empty())));
        plan_request(task_number, Arc::new(SamplerExec::new(input)))
    }

    fn plain_plan(task_number: usize) -> SetPlanRequest {
        plan_request(
            task_number,
            Arc::new(PlaceholderRowExec::new(Arc::new(Schema::empty()))),
        )
    }

    fn plan_request(task_number: usize, plan: Arc<dyn ExecutionPlan>) -> SetPlanRequest {
        SetPlanRequest {
            task_key: TaskKey {
                query_id: Uuid::nil(),
                stage_id: 0,
                task_number,
            },
            task_count: 2,
            plan: MaybeEncoded::Decoded(plan),
            dynamic_filter_remote_producer_ids: vec![],
            work_unit_feed_declarations: vec![],
            target_worker_url: Url::parse("http://worker.test").unwrap(),
            query_start_time_ns: 0,
            query_seq: 1,
        }
    }

    fn admission_config(soft: usize, hard: usize, queue_size: usize) -> WorkerAdmissionConfig {
        WorkerAdmissionConfig {
            soft_max_active_tasks: soft,
            hard_max_active_tasks: hard,
            queue_size,
            ..Default::default()
        }
    }

    #[derive(Debug)]
    struct FailingExecutePlan {
        schema: SchemaRef,
        properties: Arc<PlanProperties>,
        fail_partition: usize,
    }

    impl FailingExecutePlan {
        fn new(partitions: usize, fail_partition: usize) -> Self {
            let schema = Arc::new(Schema::empty());
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(Arc::clone(&schema)),
                Partitioning::UnknownPartitioning(partitions),
                EmissionType::Incremental,
                Boundedness::Bounded,
            ));
            Self {
                schema,
                properties,
                fail_partition,
            }
        }
    }

    impl DisplayAs for FailingExecutePlan {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "FailingExecutePlan")
        }
    }

    impl ExecutionPlan for FailingExecutePlan {
        fn name(&self) -> &'static str {
            "FailingExecutePlan"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            assert!(children.is_empty());
            Ok(self)
        }

        fn execute(
            &self,
            partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            if partition == self.fail_partition {
                return Err(exec_datafusion_err!(
                    "partition {partition} failed to execute"
                ));
            }
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                futures::stream::empty::<Result<RecordBatch>>(),
            )))
        }
    }

    fn execute_request(task_key: TaskKey) -> ExecuteTaskRequest {
        ExecuteTaskRequest {
            task_key,
            target_partition_start: 0,
            target_partition_end: 1,
            producer_head: ProducerHead::None,
        }
    }
}
