#[cfg(all(feature = "integration", test))]
mod tests {
    use datafusion::arrow::array::{ArrayRef, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::common::runtime::SpawnedTask;
    use datafusion::common::{Result, internal_err};
    use datafusion::datasource::file_format::parquet::ParquetFormat;
    use datafusion::datasource::listing::{
        ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
    };
    use datafusion::error::DataFusionError;
    use datafusion::logical_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
    use datafusion::logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
    };
    use datafusion::physical_plan::collect;
    use datafusion_distributed::test_utils::localhost::start_localhost_context_with_admission;
    use datafusion_distributed::{
        AdmissionStats, DefaultSessionBuilder, DistributedExt, Worker, WorkerAdmissionConfig,
        WorkerQueryContext, display_plan_ascii,
    };
    use parquet::arrow::ArrowWriter;
    use std::error::Error;
    use std::fs::File;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    const QUERY: &str =
        r#"SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday" ORDER BY count(*)"#;
    const GATED_QUERY: &str = r#"SELECT count(*), "RainToday" FROM weather WHERE gated_passthrough("RainToday") = "RainToday" GROUP BY "RainToday" ORDER BY count(*)"#;

    // Each test has its own gate, shared by the coordinator and localhost workers.
    #[derive(Debug)]
    struct GatedUdf {
        signature: Signature,
        release: Arc<CancellationToken>,
    }

    impl PartialEq for GatedUdf {
        fn eq(&self, other: &Self) -> bool {
            Arc::ptr_eq(&self.release, &other.release)
        }
    }

    impl Eq for GatedUdf {}

    impl std::hash::Hash for GatedUdf {
        fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
            std::ptr::hash(Arc::as_ptr(&self.release), state);
        }
    }

    impl ScalarUDFImpl for GatedUdf {
        fn name(&self) -> &str {
            "gated_passthrough"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
            Ok(arg_types[0].clone())
        }

        fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
            internal_err!("gated_passthrough requires async evaluation")
        }
    }

    #[async_trait::async_trait]
    impl AsyncScalarUDFImpl for GatedUdf {
        async fn invoke_async_with_args(
            &self,
            mut args: ScalarFunctionArgs,
        ) -> Result<ColumnarValue> {
            self.release.cancelled().await;
            Ok(args.args.remove(0))
        }
    }

    async fn register_weather_table(ctx: &datafusion::prelude::SessionContext) -> Result<PathBuf> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "RainToday",
            DataType::Utf8,
            false,
        )]));
        let batches = [
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(StringArray::from(vec!["Yes", "No", "Yes"])) as ArrayRef],
            )?,
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(StringArray::from(vec!["No", "No", "Yes"])) as ArrayRef],
            )?,
        ];
        let dir = std::env::temp_dir().join(format!("admission-weather-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        for (index, batch) in batches.into_iter().enumerate() {
            let file = File::create(dir.join(format!("part-{index}.parquet")))?;
            let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), None)?;
            writer.write(&batch)?;
            writer.flush()?;
            writer.close()?;
        }
        let config =
            ListingTableConfig::new(ListingTableUrl::parse(dir.to_string_lossy().as_ref())?)
                .with_listing_options(ListingOptions::new(Arc::new(ParquetFormat::default())))
                .infer_schema(&ctx.state())
                .await?;
        ctx.register_table("weather", Arc::new(ListingTable::try_new(config)?))?;
        Ok(dir)
    }

    /// Verify the immutable topology of the cross-worker NetworkShuffle query used by
    /// both admission tests: two stages, two tasks per stage, and two shuffle inputs.
    fn assert_two_worker_shuffle_plan(plan_text: &str) {
        let stage_headers = plan_text
            .lines()
            .filter(|line| line.contains("┌───── Stage "))
            .collect::<Vec<_>>();
        assert_eq!(
            stage_headers.len(),
            2,
            "expected exactly two distributed stages:\n{plan_text}"
        );
        assert!(
            stage_headers
                .iter()
                .any(|line| line.contains("Stage 2") && line.contains("tasks=2")),
            "Stage 2 must have two tasks:\n{plan_text}"
        );
        assert!(
            stage_headers
                .iter()
                .any(|line| line.contains("Stage 1") && line.contains("tasks=2")),
            "Stage 1 must have two tasks:\n{plan_text}"
        );
        assert!(
            plan_text
                .lines()
                .any(|line| line.contains("[Stage 2] => NetworkCoalesceExec")),
            "expected NetworkCoalesceExec between the two stages:\n{plan_text}"
        );
        let shuffle_lines = plan_text
            .lines()
            .filter(|line| line.contains("NetworkShuffleExec"))
            .collect::<Vec<_>>();
        assert_eq!(
            shuffle_lines.len(),
            1,
            "expected one NetworkShuffleExec boundary:\n{plan_text}"
        );
        assert!(
            shuffle_lines[0].contains("[Stage 1] => NetworkShuffleExec")
                && shuffle_lines[0].contains("input_tasks=2"),
            "Stage 2 must shuffle from exactly two input tasks:\n{plan_text}"
        );
    }

    fn admission_config(soft: usize, hard: usize) -> WorkerAdmissionConfig {
        WorkerAdmissionConfig {
            soft_max_active_tasks: soft,
            hard_max_active_tasks: hard,
            ..Default::default()
        }
    }

    fn set_target_partitions(ctx: &datafusion::prelude::SessionContext, partitions: usize) {
        ctx.state_ref()
            .write()
            .config_mut()
            .options_mut()
            .execution
            .target_partitions = partitions;
    }

    async fn wait_for_idle(workers: &[Worker]) -> Vec<AdmissionStats> {
        wait_for_worker_stats(workers, "admission slots did not drain", |stats| {
            stats
                .iter()
                .all(|s| s.active_tasks == 0 && s.queued_tasks == 0)
        })
        .await
    }

    async fn wait_for_worker_stats(
        workers: &[Worker],
        description: &str,
        condition: impl Fn(&[AdmissionStats]) -> bool,
    ) -> Vec<AdmissionStats> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let stats = workers
                .iter()
                .map(|worker| {
                    worker
                        .admission_stats()
                        .expect("worker should have an admission controller")
                })
                .collect::<Vec<_>>();
            if condition(&stats) {
                return stats;
            }
            assert!(Instant::now() < deadline, "{description}: {stats:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn assert_aggregation_result(batches: &[RecordBatch]) {
        let mut rows = std::collections::BTreeMap::new();
        for batch in batches {
            let schema = batch.schema();
            let count_index = schema.index_of("count(*)").expect("count column");
            let rain_index = schema.index_of("RainToday").expect("RainToday column");
            for row in 0..batch.num_rows() {
                let count = array_value_to_string(batch.column(count_index), row)
                    .expect("count value")
                    .parse::<i64>()
                    .expect("numeric count");
                let label =
                    array_value_to_string(batch.column(rain_index), row).expect("RainToday value");
                assert!(rows.insert(label, count).is_none());
            }
        }
        assert_eq!(
            rows,
            std::collections::BTreeMap::from([("No".to_string(), 3), ("Yes".to_string(), 3),])
        );
    }

    #[tokio::test]
    async fn network_shuffle_oldest_query_bypasses_soft_across_workers()
    -> Result<(), Box<dyn Error>> {
        let (ctx, _guard, workers) = start_localhost_context_with_admission(
            2,
            DefaultSessionBuilder,
            admission_config(1, 2),
        )
        .await;
        set_target_partitions(&ctx, 2);
        let table_path = register_weather_table(&ctx).await?;

        let plan = ctx.sql(QUERY).await?.create_physical_plan().await?;
        let plan_text = display_plan_ascii(plan.as_ref(), false);
        assert_two_worker_shuffle_plan(&plan_text);

        let batches = tokio::time::timeout(Duration::from_secs(10), collect(plan, ctx.task_ctx()))
            .await
            .expect("oldest query did not pass soft limit within 10s")?;
        assert_aggregation_result(&batches);

        let stats = wait_for_idle(&workers).await;
        assert!(stats.iter().all(|stats| stats.rejected_total == 0));
        assert!(
            stats.iter().all(|stats| stats.peak_active_tasks == 2),
            "each worker must have reached the soft-limit headroom: {stats:?}"
        );
        drop(ctx);
        tokio::fs::remove_dir_all(table_path).await?;
        Ok(())
    }

    #[tokio::test]
    async fn dynamic_network_shuffle_oldest_query_bypasses_soft_across_workers()
    -> Result<(), Box<dyn Error>> {
        let (mut ctx, _guard, workers) = start_localhost_context_with_admission(
            2,
            DefaultSessionBuilder,
            admission_config(1, 2),
        )
        .await;
        ctx.set_distributed_dynamic_task_count(true)?;
        ctx.set_distributed_dynamic_bytes_per_partition(1)?;
        set_target_partitions(&ctx, 2);
        let table_path = register_weather_table(&ctx).await?;

        let plan = ctx.sql(QUERY).await?.create_physical_plan().await?;
        let batches = tokio::time::timeout(Duration::from_secs(10), collect(plan, ctx.task_ctx()))
            .await
            .expect("dynamic oldest query did not pass soft limit within 10s")?;
        assert_aggregation_result(&batches);

        let stats = wait_for_idle(&workers).await;
        assert!(stats.iter().all(|stats| stats.rejected_total == 0));
        assert!(
            stats.iter().all(|stats| stats.peak_active_tasks == 2),
            "both workers should reach the soft-limit headroom in the dynamic plan: {stats:?}"
        );
        drop(ctx);
        tokio::fs::remove_dir_all(table_path).await?;
        Ok(())
    }

    #[tokio::test]
    async fn network_shuffle_hard_limit_fails_fast_and_releases_slots() -> Result<(), Box<dyn Error>>
    {
        let (ctx, _guard, workers) = start_localhost_context_with_admission(
            2,
            DefaultSessionBuilder,
            admission_config(1, 1),
        )
        .await;
        set_target_partitions(&ctx, 2);
        let table_path = register_weather_table(&ctx).await?;

        let plan = ctx.sql(QUERY).await?.create_physical_plan().await?;
        let plan_text = display_plan_ascii(plan.as_ref(), false);
        assert_two_worker_shuffle_plan(&plan_text);

        let started = Instant::now();
        let error = tokio::time::timeout(Duration::from_secs(5), collect(plan, ctx.task_ctx()))
            .await
            .expect("hard limit should fail before the admission wait timeout")
            .expect_err("hard limit must reject the query");
        assert!(
            error
                .to_string()
                .contains("worker admission hard limit exceeded"),
            "unexpected error: {error}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "hard limit failure took too long: {:?}",
            started.elapsed()
        );

        let stats = wait_for_idle(&workers).await;
        assert!(
            stats.iter().any(|stats| stats.rejected_total > 0),
            "expected at least one hard-limit rejection: {stats:?}"
        );
        assert!(
            stats.iter().all(|stats| stats.peak_active_tasks <= 1),
            "hard=1 must never observe more than one active task: {stats:?}"
        );
        drop(ctx);
        tokio::fs::remove_dir_all(table_path).await?;
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_queries_wait_behind_oldest_and_then_complete() -> Result<(), Box<dyn Error>>
    {
        let release = Arc::new(CancellationToken::new());
        let udf = AsyncScalarUDF::new(Arc::new(GatedUdf {
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Volatile),
            release: Arc::clone(&release),
        }))
        .into_scalar_udf();
        let worker_udf = Arc::new(udf.clone());
        let (ctx, _guard, workers) = start_localhost_context_with_admission(
            2,
            move |ctx: WorkerQueryContext| {
                let udf = Arc::clone(&worker_udf);
                async move { Ok(ctx.builder.with_scalar_functions(vec![udf]).build()) }
            },
            admission_config(1, 2),
        )
        .await;
        ctx.register_udf(udf);
        set_target_partitions(&ctx, 2);
        let table_path = register_weather_table(&ctx).await?;

        let first_plan = ctx.sql(GATED_QUERY).await?.create_physical_plan().await?;
        let second_plan = ctx.sql(QUERY).await?.create_physical_plan().await?;
        assert_two_worker_shuffle_plan(&display_plan_ascii(first_plan.as_ref(), false));
        assert_two_worker_shuffle_plan(&display_plan_ascii(second_plan.as_ref(), false));

        let (first_result, second_result) = tokio::time::timeout(Duration::from_secs(15), async {
            let first = SpawnedTask::spawn(collect(first_plan, ctx.task_ctx()));
            wait_for_worker_stats(
                &workers,
                "oldest query should fill the hard limit",
                |stats| stats.iter().any(|s| s.active_tasks == 2),
            )
            .await;

            let second = SpawnedTask::spawn(collect(second_plan, ctx.task_ctx()));
            let queued = wait_for_worker_stats(
                &workers,
                "younger query should wait at the hard limit",
                |stats| {
                    stats
                        .iter()
                        .any(|s| s.active_tasks == 2 && s.queued_tasks > 0)
                },
            )
            .await;
            assert!(
                queued
                    .iter()
                    .any(|s| s.active_tasks == 2 && s.queued_tasks > 0),
                "younger query must wait behind the oldest query: {queued:?}"
            );
            release.cancel();
            tokio::join!(first, second)
        })
        .await
        .expect("queries did not complete within 15s");
        let first_batches = first_result.expect("first query task panicked")?;
        let second_batches = second_result.expect("second query task panicked")?;
        assert_aggregation_result(&first_batches);
        assert_aggregation_result(&second_batches);

        let stats = wait_for_idle(&workers).await;
        assert!(
            stats
                .iter()
                .all(|stats| stats.rejected_total == 0 && stats.peak_active_tasks == 2),
            "both queries must complete through the soft headroom: {stats:?}"
        );
        drop(ctx);
        tokio::fs::remove_dir_all(table_path).await?;
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_eight_two_stage_queries_complete_with_low_limits()
    -> Result<(), Box<dyn Error>> {
        let (ctx, _guard, workers) = start_localhost_context_with_admission(
            3,
            DefaultSessionBuilder,
            admission_config(2, 4),
        )
        .await;
        set_target_partitions(&ctx, 3);
        let table_path = register_weather_table(&ctx).await?;

        let mut queries = Vec::new();
        for _ in 0..8 {
            let ctx = ctx.clone();
            queries.push(SpawnedTask::spawn(async move {
                let plan = ctx.sql(QUERY).await?.create_physical_plan().await?;
                collect(plan, ctx.task_ctx()).await
            }));
        }
        let results = tokio::time::timeout(Duration::from_secs(10), async {
            let mut results = Vec::with_capacity(queries.len());
            for query in queries {
                results.push(query.await.expect("query task panicked")?);
            }
            Ok::<_, DataFusionError>(results)
        })
        .await
        .expect("concurrent queries did not complete within 10s")?;

        for batches in results {
            assert_aggregation_result(&batches);
        }
        let stats = wait_for_idle(&workers).await;
        assert!(
            stats.iter().all(|stats| stats.rejected_total == 0),
            "no query should time out or be rejected: {stats:?}"
        );
        assert!(
            stats.iter().all(|stats| stats.peak_active_tasks >= 2),
            "low soft/hard limits should have been exercised: {stats:?}"
        );
        drop(ctx);
        tokio::fs::remove_dir_all(table_path).await?;
        Ok(())
    }
}
