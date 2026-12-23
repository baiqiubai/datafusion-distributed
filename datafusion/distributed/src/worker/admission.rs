use super::task_data::TaskOutcomeTracker;
use crate::{MemoryStatusMonitor, TaskKey, TaskOutcome};
use datafusion::common::{DataFusionError, HashMap};
use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex, Once, Weak};
use std::time::Duration;
use tokio::sync::watch;
use uuid::Uuid;

/// Limits apply to distinct task keys. Every wait has a finite deadline since
/// an upstream task can be needed by a downstream task already holding a slot.
#[derive(Clone, Debug)]
pub struct WorkerAdmissionConfig {
    /// Maximum active tasks across queries on this worker. Zero is unlimited.
    pub max_active_tasks: usize,
    /// Maximum active tasks per query on this worker. Zero is unlimited.
    pub max_active_tasks_per_query: usize,
    /// Number of distinct task keys that may wait. Zero disables queuing.
    pub queue_size: usize,
    /// Maximum time one ExecuteTask request may wait for a slot.
    pub admission_wait_timeout: Duration,
}

impl Default for WorkerAdmissionConfig {
    fn default() -> Self {
        Self {
            max_active_tasks: 0,
            max_active_tasks_per_query: 0,
            queue_size: 256,
            admission_wait_timeout: Duration::from_secs(30),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionError {
    QueueFull,
    Timeout,
    TaskFinished,
}

impl fmt::Display for AdmissionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::QueueFull => "worker admission queue full",
            Self::Timeout => "worker admission wait timed out",
            Self::TaskFinished => "worker task closed or already finished",
        })
    }
}

impl std::error::Error for AdmissionError {}

impl From<AdmissionError> for DataFusionError {
    fn from(error: AdmissionError) -> Self {
        match error {
            AdmissionError::TaskFinished => Self::Execution(error.to_string()),
            AdmissionError::QueueFull | AdmissionError::Timeout => {
                Self::ResourcesExhausted(error.to_string())
            }
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AdmissionStats {
    pub active_tasks: usize,
    pub queued_tasks: usize,
    /// Requests rejected because the queue was full or their wait timed out.
    pub rejected_total: u64,
}

#[derive(Default)]
struct AdmissionState {
    worker_active: usize,
    per_query_active: HashMap<Uuid, usize>,
    task_slots: HashMap<TaskKey, TaskSlot>,
    waiters: VecDeque<TaskKey>,
    rejected_total: u64,
}

enum TaskState {
    // Each request subscribes before releasing the state lock. A single
    // notification admits them all. Closing the sender alone means failure.
    Waiting(watch::Sender<()>),
    // Speculative input is running or buffered. The first ExecuteTask
    // takes over this slot without checking memory a second time.
    Sampling,
    Active,
    Finished,
}

struct TaskSlot {
    // A replacement SetPlan can reuse the same key. Old channel teardown
    // must never close a newer plan or subtract from its reservations.
    owner: Weak<TaskOutcomeTracker>,
    // Includes requests waiting to be polled and streams still being built.
    streams: usize,
    state: TaskState,
}

impl TaskSlot {
    fn belongs_to(&self, tracker: &Arc<TaskOutcomeTracker>) -> bool {
        self.owner.as_ptr() == Arc::as_ptr(tracker)
    }
}

pub struct WorkerAdmissionController {
    monitor: Option<Arc<MemoryStatusMonitor>>,
    watcher: Once,
    cfg: WorkerAdmissionConfig,
    state: Mutex<AdmissionState>,
}

impl WorkerAdmissionController {
    /// May be constructed before the runtime starts. With no monitor only
    /// concurrency limits and the bounded wait queue apply.
    pub fn new(
        monitor: impl Into<Option<Arc<MemoryStatusMonitor>>>,
        cfg: WorkerAdmissionConfig,
    ) -> Arc<Self> {
        Arc::new(Self {
            monitor: monitor.into(),
            watcher: Once::new(),
            cfg,
            state: Mutex::new(AdmissionState::default()),
        })
    }

    // Subscribe before the first memory check so a recovery between the
    // check and enqueue cannot be missed. All worker clones share this Once.
    fn ensure_memory_watcher(self: &Arc<Self>) {
        let Some(monitor) = &self.monitor else {
            return;
        };
        self.watcher.call_once(|| {
            let mut samples = monitor.subscribe();
            let weak = Arc::downgrade(self);
            #[allow(clippy::disallowed_methods)]
            tokio::spawn(async move {
                // Pool usage may recover between two Normal samples.
                while samples.changed().await.is_ok() {
                    let Some(controller) = weak.upgrade() else {
                        break;
                    };
                    controller.drain_waiters();
                }
            });
        });
    }

    pub fn stats(&self) -> AdmissionStats {
        let state = self.state.lock().unwrap();
        AdmissionStats {
            active_tasks: state.worker_active,
            queued_tasks: state.waiters.len(),
            rejected_total: state.rejected_total,
        }
    }

    fn can_admit(&self, state: &AdmissionState, key: TaskKey) -> bool {
        let cfg = &self.cfg;
        (cfg.max_active_tasks == 0 || state.worker_active < cfg.max_active_tasks)
            && (cfg.max_active_tasks_per_query == 0
                || state
                    .per_query_active
                    .get(&key.query_id)
                    .copied()
                    .unwrap_or(0)
                    < cfg.max_active_tasks_per_query)
            && self
                .monitor
                .as_ref()
                .is_none_or(|monitor| monitor.check_admission_memory())
    }

    fn activate_task(state: &mut AdmissionState, key: TaskKey) {
        state.worker_active += 1;
        *state.per_query_active.entry(key.query_id).or_default() += 1;
    }

    // Planning must not wait for a permit held by another sampler whose
    // output can only be consumed once planning has completed.
    pub(super) fn try_acquire_sampling(
        &self,
        key: TaskKey,
        tracker: &Arc<TaskOutcomeTracker>,
    ) -> bool {
        let mut state = self.state.lock().unwrap();
        if tracker.is_closed()
            || state.task_slots.contains_key(&key)
            || !self.can_admit(&state, key)
        {
            return false;
        }
        Self::activate_task(&mut state, key);
        state.task_slots.insert(
            key,
            TaskSlot {
                owner: Arc::downgrade(tracker),
                streams: 0,
                state: TaskState::Sampling,
            },
        );
        true
    }

    pub(super) async fn acquire(
        self: &Arc<Self>,
        key: TaskKey,
        tracker: Arc<TaskOutcomeTracker>,
        partition_count: usize,
        stream_count: usize,
    ) -> Result<StreamReservation, AdmissionError> {
        debug_assert!(stream_count > 0);
        self.ensure_memory_watcher();
        let receiver = {
            let mut state = self.state.lock().unwrap();
            if tracker.is_closed()
                || !matches!(tracker.outcome(partition_count), TaskOutcome::Incomplete)
            {
                return Err(AdmissionError::TaskFinished);
            }
            if let Some(slot) = state.task_slots.get_mut(&key) {
                if !slot.belongs_to(&tracker) {
                    return Err(AdmissionError::TaskFinished);
                }
                let rx = match &slot.state {
                    TaskState::Finished => return Err(AdmissionError::TaskFinished),
                    TaskState::Waiting(tx) => Some(tx.subscribe()),
                    TaskState::Sampling => {
                        slot.state = TaskState::Active;
                        None
                    }
                    TaskState::Active => None,
                };
                slot.streams += stream_count;
                rx
            } else {
                let (status, rx) = if self.can_admit(&state, key) {
                    Self::activate_task(&mut state, key);
                    (TaskState::Active, None)
                } else {
                    if state.waiters.len() >= self.cfg.queue_size {
                        state.rejected_total += 1;
                        return Err(AdmissionError::QueueFull);
                    }
                    let (tx, rx) = watch::channel(());
                    state.waiters.push_back(key);
                    (TaskState::Waiting(tx), Some(rx))
                };
                state.task_slots.insert(
                    key,
                    TaskSlot {
                        owner: Arc::downgrade(&tracker),
                        streams: stream_count,
                        state: status,
                    },
                );
                rx
            }
        };

        // Construct only after registration, before the first await. Cancellation
        // of this future drops the reservation in both Waiting and Active.
        let reservation = StreamReservation {
            task: Arc::new(AdmittedTask {
                controller: Arc::clone(self),
                key,
                tracker,
                partition_count,
            }),
            remaining: stream_count,
        };
        if let Some(mut rx) = receiver {
            match tokio::time::timeout(self.cfg.admission_wait_timeout, rx.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => return Err(AdmissionError::TaskFinished),
                Err(_) => self.resolve_timeout(&reservation.task)?,
            }
            // The channel may have closed after the queue was drained but
            // before this future received its notification.
            if reservation.task.tracker.is_closed() {
                return Err(AdmissionError::TaskFinished);
            }
        }
        Ok(reservation)
    }

    // drain_waiters activates under the lock and sends notifications later.
    // Resolve the deadline against the slot, even when the wakeup is in flight.
    fn resolve_timeout(&self, task: &AdmittedTask) -> Result<(), AdmissionError> {
        let mut state = self.state.lock().unwrap();
        let Some(slot) = state.task_slots.get(&task.key) else {
            return Err(AdmissionError::TaskFinished);
        };
        if !slot.belongs_to(&task.tracker) || task.tracker.is_closed() {
            return Err(AdmissionError::TaskFinished);
        }
        match slot.state {
            TaskState::Active => Ok(()),
            TaskState::Finished | TaskState::Sampling => Err(AdmissionError::TaskFinished),
            TaskState::Waiting(_) => {
                state.rejected_total += 1;
                Err(AdmissionError::Timeout)
            }
        }
    }

    fn drain_waiters(&self) {
        for tx in self.activate_waiters() {
            tx.send_replace(());
        }
    }

    // Return the senders so wakeups always happen outside the state lock.
    fn activate_waiters(&self) -> Vec<watch::Sender<()>> {
        let mut ready = Vec::new();
        {
            let mut state = self.state.lock().unwrap();
            for _ in 0..state.waiters.len() {
                let key = state.waiters.pop_front().expect("queued task");
                if !self.can_admit(&state, key) {
                    state.waiters.push_back(key);
                    continue;
                }
                let slot = state
                    .task_slots
                    .get_mut(&key)
                    .expect("queued task has a slot");
                let TaskState::Waiting(tx) = std::mem::replace(&mut slot.state, TaskState::Active)
                else {
                    unreachable!("only waiting tasks are queued");
                };
                Self::activate_task(&mut state, key);
                ready.push(tx);
            }
        }
        ready
    }

    // Both unbuilt reservations and built streams own part of the same count.
    // Only the transition to zero can return a task slot.
    fn release_streams(&self, task: &AdmittedTask, count: usize) {
        let key = task.key;
        let mut state = self.state.lock().unwrap();
        let Some(slot) = state.task_slots.get_mut(&key) else {
            return;
        };
        if !slot.belongs_to(&task.tracker) || matches!(slot.state, TaskState::Finished) {
            return;
        }
        let Some(remaining) = slot.streams.checked_sub(count) else {
            // This also runs in Drop. Preserve the slot and avoid a second
            // panic or returning capacity for a mismatched release.
            eprintln!(
                "worker admission: invalid release for {key:?}, registered={}, released={count}",
                slot.streams
            );
            return;
        };
        slot.streams = remaining;
        if slot.streams != 0 {
            return;
        }
        if matches!(slot.state, TaskState::Waiting(_)) {
            state.waiters.retain(|queued| *queued != key);
            state.task_slots.remove(&key);
            return;
        }
        if task.tracker.is_closed()
            || matches!(
                task.tracker.outcome(task.partition_count),
                TaskOutcome::Incomplete
            )
        {
            // An idle, incomplete task can accept a later partition range.
            state.task_slots.remove(&key);
        } else {
            slot.state = TaskState::Finished;
        }
        Self::deactivate_task(&mut state, key);
        drop(state);
        self.drain_waiters();
    }

    fn deactivate_task(state: &mut AdmissionState, key: TaskKey) {
        state.worker_active -= 1;
        let active = state
            .per_query_active
            .get_mut(&key.query_id)
            .expect("active query");
        *active -= 1;
        if *active == 0 {
            state.per_query_active.remove(&key.query_id);
        }
    }

    /// Stop late readers of the retired TaskData, including those that read
    /// the cached plan just before the channel was sealed.
    pub(super) fn remove_task(&self, key: TaskKey, tracker: &Arc<TaskOutcomeTracker>) {
        let mut state = self.state.lock().unwrap();
        tracker.close();
        let Some(slot) = state.task_slots.get(&key) else {
            return;
        };
        if !slot.belongs_to(tracker) {
            return;
        }
        let sampling = matches!(slot.state, TaskState::Sampling);
        match slot.state {
            TaskState::Active => return, // outstanding guards own the final release
            TaskState::Sampling => Self::deactivate_task(&mut state, key),
            TaskState::Waiting(_) => state.waiters.retain(|queued| *queued != key),
            TaskState::Finished => {}
        }
        let removed = state.task_slots.remove(&key);
        drop(state);
        drop(removed);
        if sampling {
            self.drain_waiters();
        }
    }

    pub(super) fn watch_task(
        self: &Arc<Self>,
        key: TaskKey,
        tracker: &Arc<TaskOutcomeTracker>,
    ) -> ChannelGuard {
        ChannelGuard {
            controller: Arc::clone(self),
            key,
            tracker: Arc::clone(tracker),
        }
    }
}

/// Also covers coordinator-channel setup errors and cancellation of the reader.
pub(super) struct ChannelGuard {
    controller: Arc<WorkerAdmissionController>,
    key: TaskKey,
    tracker: Arc<TaskOutcomeTracker>,
}

impl Drop for ChannelGuard {
    fn drop(&mut self) {
        self.controller.remove_task(self.key, &self.tracker);
    }
}

struct AdmittedTask {
    controller: Arc<WorkerAdmissionController>,
    key: TaskKey,
    tracker: Arc<TaskOutcomeTracker>,
    partition_count: usize,
}

/// A request owns all its registered streams until they are handed off.
pub(super) struct StreamReservation {
    task: Arc<AdmittedTask>,
    remaining: usize,
}

impl StreamReservation {
    pub(super) fn take_stream(&mut self) -> Option<PartitionStreamGuard> {
        self.remaining = self.remaining.checked_sub(1)?;
        Some(PartitionStreamGuard(Arc::clone(&self.task)))
    }
}

impl Drop for StreamReservation {
    fn drop(&mut self) {
        if self.remaining != 0 {
            self.task
                .controller
                .release_streams(&self.task, self.remaining);
        }
    }
}

/// Owned only by the stream's end marker. Polling it to EOS or dropping it
/// early consumes this guard exactly once, including unpolled streams.
pub(super) struct PartitionStreamGuard(Arc<AdmittedTask>);

impl Drop for PartitionStreamGuard {
    fn drop(&mut self) {
        self.0.controller.release_streams(&self.0, 1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryMonitorConfig;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
    use futures::{FutureExt, StreamExt, stream};

    fn key(query: u128, task_number: usize) -> TaskKey {
        TaskKey {
            query_id: Uuid::from_u128(query),
            stage_id: 0,
            task_number,
        }
    }

    fn controller(cfg: WorkerAdmissionConfig) -> Arc<WorkerAdmissionController> {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        WorkerAdmissionController::new(monitor(pool), cfg)
    }

    fn monitor(pool: Arc<dyn MemoryPool>) -> Arc<MemoryStatusMonitor> {
        MemoryStatusMonitor::new(
            pool,
            100,
            Duration::from_secs(60),
            MemoryMonitorConfig {
                pod_memory_limit_bytes: Some(u64::MAX),
                ..Default::default()
            },
        )
    }

    #[test]
    fn construction_does_not_require_a_tokio_runtime() {
        let ctl = controller(Default::default());
        assert!(!ctl.watcher.is_completed());
        assert_eq!(ctl.stats(), AdmissionStats::default());
    }

    #[tokio::test]
    async fn deadline_observes_activation_before_notification() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let memory = MemoryConsumer::new("test").register(&pool);
        memory.try_grow(85).unwrap();
        let ctl = WorkerAdmissionController::new(
            monitor(pool),
            WorkerAdmissionConfig {
                admission_wait_timeout: Duration::from_millis(5),
                ..Default::default()
            },
        );
        let mut waiting = Box::pin(ctl.acquire(key(2, 0), Default::default(), 1, 1));
        assert!(waiting.as_mut().now_or_never().is_none());
        memory.shrink(85);
        // Hold the notification until the timeout actually fires.
        let delayed = ctl.activate_waiters();
        assert_eq!(delayed.len(), 1);
        let admitted = waiting.await.unwrap();
        drop(delayed);
        assert_eq!(ctl.stats().active_tasks, 1);
        assert_eq!(ctl.stats().rejected_total, 0);
        ctl.remove_task(key(2, 0), &admitted.task.tracker);
        assert_eq!(
            ctl.resolve_timeout(&admitted.task),
            Err(AdmissionError::TaskFinished)
        );
        drop(admitted);
        assert_eq!(ctl.stats(), AdmissionStats::default());
    }

    #[tokio::test]
    async fn oversized_release_preserves_the_registered_streams() {
        let ctl = controller(Default::default());
        let request = ctl
            .acquire(key(1, 0), Default::default(), 1, 1)
            .await
            .unwrap();
        ctl.release_streams(&request.task, 2);
        assert_eq!(ctl.stats().active_tasks, 1);
        drop(request);
        assert_eq!(ctl.stats(), AdmissionStats::default());
    }

    #[tokio::test]
    async fn one_slot_per_key_and_cancellation_only_rolls_back_its_own_streams() {
        let ctl = controller(WorkerAdmissionConfig {
            max_active_tasks: 1,
            queue_size: 3,
            ..Default::default()
        });
        let first = ctl
            .acquire(key(1, 0), Default::default(), 1, 1)
            .await
            .unwrap();
        let tracker = Arc::new(TaskOutcomeTracker::default());
        let mut b = Box::pin(ctl.acquire(key(2, 0), tracker.clone(), 8, 4));
        let mut c = Box::pin(ctl.acquire(key(2, 0), tracker.clone(), 8, 4));
        let mut d = Box::pin(ctl.acquire(key(3, 0), Default::default(), 1, 1));
        let mut e = Box::pin(ctl.acquire(key(4, 0), Default::default(), 1, 1));
        assert!(b.as_mut().now_or_never().is_none());
        assert!(c.as_mut().now_or_never().is_none());
        assert!(d.as_mut().now_or_never().is_none());
        assert!(e.as_mut().now_or_never().is_none());
        assert_eq!(ctl.stats().queued_tasks, 3);
        assert!(matches!(
            ctl.acquire(key(5, 0), Default::default(), 1, 1).await,
            Err(AdmissionError::QueueFull)
        ));
        drop(first);
        // Both requests are registered before either future polls the wakeup.
        drop(b);
        let mut reservation = c.await.unwrap();
        let guard = reservation.take_stream().unwrap();
        drop(reservation);
        assert_eq!(ctl.stats().active_tasks, 1);
        assert_eq!(ctl.stats().queued_tasks, 2);
        let other = ctl.acquire(key(2, 0), tracker, 8, 4).await.unwrap();
        drop(guard);
        assert_eq!(ctl.stats().active_tasks, 1);
        drop(d);
        assert_eq!(ctl.stats().queued_tasks, 1);
        drop(e);
        assert_eq!(ctl.stats().queued_tasks, 0);
        drop(other);
        assert_eq!(ctl.stats().active_tasks, 0);
        assert_eq!(ctl.stats().queued_tasks, 0);
        assert_eq!(ctl.stats().rejected_total, 1);
    }

    #[tokio::test]
    async fn waiter_queue_is_fifo_and_cancelled_waiter_frees_a_queue_slot() {
        let ctl = controller(WorkerAdmissionConfig {
            max_active_tasks: 1,
            queue_size: 3,
            ..Default::default()
        });
        let first = ctl
            .acquire(key(1, 0), Default::default(), 1, 1)
            .await
            .unwrap();
        let mut k2 = Box::pin(ctl.acquire(key(2, 0), Default::default(), 1, 1));
        let mut k3 = Box::pin(ctl.acquire(key(3, 0), Default::default(), 1, 1));
        let mut k4 = Box::pin(ctl.acquire(key(4, 0), Default::default(), 1, 1));
        assert!(k2.as_mut().now_or_never().is_none());
        assert!(k3.as_mut().now_or_never().is_none());
        assert!(k4.as_mut().now_or_never().is_none());
        assert_eq!(ctl.stats().queued_tasks, 3);
        assert!(matches!(
            ctl.acquire(key(5, 0), Default::default(), 1, 1).await,
            Err(AdmissionError::QueueFull)
        ));
        assert_eq!(ctl.stats().queued_tasks, 3);
        assert_eq!(ctl.stats().rejected_total, 1);

        drop(k3);
        assert_eq!(ctl.stats().queued_tasks, 2);
        let mut k6 = Box::pin(ctl.acquire(key(6, 0), Default::default(), 1, 1));
        assert!(k6.as_mut().now_or_never().is_none());
        assert_eq!(ctl.stats().queued_tasks, 3);

        drop(first);
        let r2 = k2.now_or_never().unwrap().unwrap();
        assert!(k4.as_mut().now_or_never().is_none());
        assert!(k6.as_mut().now_or_never().is_none());
        assert_eq!(ctl.stats().active_tasks, 1);
        assert_eq!(ctl.stats().queued_tasks, 2);

        drop(r2);
        let r4 = k4.now_or_never().unwrap().unwrap();
        assert!(k6.as_mut().now_or_never().is_none());
        assert_eq!(ctl.stats().active_tasks, 1);
        assert_eq!(ctl.stats().queued_tasks, 1);

        drop(r4);
        let r6 = k6.now_or_never().unwrap().unwrap();
        assert_eq!(ctl.stats().active_tasks, 1);
        assert_eq!(ctl.stats().queued_tasks, 0);
        drop(r6);
        assert_eq!(ctl.stats().active_tasks, 0);
        assert_eq!(ctl.stats().queued_tasks, 0);
        assert_eq!(ctl.stats().rejected_total, 1);
    }

    #[tokio::test]
    async fn query_limit_does_not_block_another_query_in_the_queue() {
        let ctl = WorkerAdmissionController::new(
            None,
            WorkerAdmissionConfig {
                max_active_tasks: 2,
                max_active_tasks_per_query: 1,
                ..Default::default()
            },
        );
        let a = ctl
            .acquire(key(1, 0), Default::default(), 1, 1)
            .await
            .unwrap();
        let b = ctl
            .acquire(key(2, 0), Default::default(), 1, 1)
            .await
            .unwrap();
        let mut same = Box::pin(ctl.acquire(key(1, 1), Default::default(), 1, 1));
        let mut other = Box::pin(ctl.acquire(key(3, 0), Default::default(), 1, 1));
        assert!(same.as_mut().now_or_never().is_none());
        assert!(other.as_mut().now_or_never().is_none());
        drop(b);
        let third = other.now_or_never().unwrap().unwrap();
        assert!(same.as_mut().now_or_never().is_none());
        drop(a);
        drop(same.now_or_never().unwrap().unwrap());
        drop(third);
        assert_eq!(ctl.stats(), AdmissionStats::default());
    }

    #[tokio::test]
    async fn timeout_and_dropped_future_remove_the_last_waiter() {
        let ctl = controller(WorkerAdmissionConfig {
            max_active_tasks: 1,
            admission_wait_timeout: Duration::from_millis(5),
            ..Default::default()
        });
        let first = ctl
            .acquire(key(1, 0), Default::default(), 1, 1)
            .await
            .unwrap();
        let tracker = Arc::new(TaskOutcomeTracker::default());
        let mut waiting = Box::pin(ctl.acquire(key(2, 0), tracker.clone(), 2, 1));
        assert!(waiting.as_mut().now_or_never().is_none());
        assert!(matches!(
            ctl.acquire(key(2, 0), tracker, 2, 1).await,
            Err(AdmissionError::Timeout)
        ));
        assert_eq!(ctl.stats().queued_tasks, 1);
        drop(waiting);
        assert_eq!(ctl.stats().queued_tasks, 0);
        assert_eq!(ctl.stats().rejected_total, 1);
        drop(first);
        assert_eq!(ctl.stats().active_tasks, 0);
    }

    #[tokio::test]
    async fn channel_close_wakes_waiters_and_defers_active_release() {
        let ctl = controller(WorkerAdmissionConfig {
            max_active_tasks: 1,
            ..Default::default()
        });
        let tracker = Arc::new(TaskOutcomeTracker::default());
        let first = ctl.acquire(key(1, 0), tracker.clone(), 2, 1).await.unwrap();
        let queued = Arc::new(TaskOutcomeTracker::default());
        let channel = ctl.watch_task(key(2, 0), &queued);
        let mut waiting = Box::pin(ctl.acquire(key(2, 0), queued, 1, 1));
        assert!(waiting.as_mut().now_or_never().is_none());
        drop(channel);
        assert!(matches!(waiting.await, Err(AdmissionError::TaskFinished)));
        ctl.remove_task(key(1, 0), &tracker);
        assert!(matches!(
            ctl.acquire(key(1, 0), tracker, 2, 1).await,
            Err(AdmissionError::TaskFinished)
        ));
        assert_eq!(ctl.stats().active_tasks, 1);
        drop(first);
        assert_eq!(ctl.stats(), AdmissionStats::default());
    }

    #[tokio::test]
    async fn early_drop_is_idle_only_unique_eos_completes_the_task() {
        let ctl = controller(Default::default());
        let tracker = Arc::new(TaskOutcomeTracker::default());
        let task = key(1, 0);
        let mut request = ctl.acquire(task, tracker.clone(), 2, 1).await.unwrap();
        let early = tracker.track(0, stream::pending(), request.take_stream());
        assert!(request.take_stream().is_none());
        drop(early);
        assert_eq!(ctl.stats().active_tasks, 0);
        assert!(matches!(tracker.outcome(2), TaskOutcome::Incomplete));
        for partition in [1, 1, 0] {
            let mut request = ctl.acquire(task, tracker.clone(), 2, 1).await.unwrap();
            let mut output = tracker
                .track(partition, stream::empty(), request.take_stream())
                .boxed();
            assert!(output.next().await.is_none());
            assert_eq!(ctl.stats().active_tasks, 0);
        }
        assert!(matches!(tracker.outcome(2), TaskOutcome::Succeeded));
        assert!(matches!(
            ctl.acquire(task, tracker.clone(), 2, 1).await,
            Err(AdmissionError::TaskFinished)
        ));
        ctl.remove_task(task, &tracker);
        assert!(ctl.state.lock().unwrap().task_slots.is_empty());
    }

    #[tokio::test]
    async fn stream_error_closes_task_but_other_streams_retain_the_slot() {
        let ctl = controller(Default::default());
        let tracker = Arc::new(TaskOutcomeTracker::default());
        let task = key(1, 0);
        let mut request = ctl.acquire(task, tracker.clone(), 3, 3).await.unwrap();
        let failed = stream::iter([Err(DataFusionError::Execution("failed".into()))]);
        let mut output = tracker.track(0, failed, request.take_stream()).boxed();
        let second = request.take_stream().unwrap();
        drop(request);
        assert!(output.next().await.unwrap().is_err());
        drop(output);
        assert!(matches!(tracker.outcome(3), TaskOutcome::Failed(_)));
        assert!(matches!(
            ctl.acquire(task, tracker, 3, 1).await,
            Err(AdmissionError::TaskFinished)
        ));
        assert_eq!(ctl.stats().active_tasks, 1);
        drop(second);
        assert_eq!(ctl.stats().active_tasks, 0);
    }

    #[tokio::test]
    async fn live_pool_pressure_queues_until_a_new_normal_sample() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let memory = MemoryConsumer::new("test").register(&pool);
        let monitor = monitor(pool);
        let ctl = WorkerAdmissionController::new(monitor.clone(), Default::default());
        memory.try_grow(85).unwrap();
        let mut waiting = Box::pin(ctl.acquire(key(1, 0), Default::default(), 1, 1));
        assert!(waiting.as_mut().now_or_never().is_none());
        assert_eq!(ctl.stats().queued_tasks, 1);
        memory.shrink(85);
        monitor.start().unwrap();
        let request = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ctl.stats().active_tasks, 1);
        drop(request);
        assert_eq!(ctl.stats(), AdmissionStats::default());
    }

    #[tokio::test]
    async fn memory_pressure_blocks_full_queue_until_recovery_admits_all_waiters() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let memory = MemoryConsumer::new("test").register(&pool);
        let monitor = monitor(pool);
        let ctl = WorkerAdmissionController::new(
            monitor.clone(),
            WorkerAdmissionConfig {
                max_active_tasks: 4,
                queue_size: 3,
                ..Default::default()
            },
        );
        let first = ctl
            .acquire(key(1, 0), Default::default(), 1, 1)
            .await
            .unwrap();
        let second = ctl
            .acquire(key(2, 0), Default::default(), 1, 1)
            .await
            .unwrap();
        assert_eq!(ctl.stats().active_tasks, 2);

        memory.try_grow(85).unwrap();
        let mut k3 = Box::pin(ctl.acquire(key(3, 0), Default::default(), 1, 1));
        let mut k4 = Box::pin(ctl.acquire(key(4, 0), Default::default(), 1, 1));
        let mut k5 = Box::pin(ctl.acquire(key(5, 0), Default::default(), 1, 1));
        assert!(k3.as_mut().now_or_never().is_none());
        assert!(k4.as_mut().now_or_never().is_none());
        assert!(k5.as_mut().now_or_never().is_none());
        assert_eq!(ctl.stats().queued_tasks, 3);
        assert!(matches!(
            ctl.acquire(key(6, 0), Default::default(), 1, 1).await,
            Err(AdmissionError::QueueFull)
        ));
        assert_eq!(ctl.stats().queued_tasks, 3);
        assert_eq!(ctl.stats().rejected_total, 1);

        drop(first);
        assert_eq!(ctl.stats().active_tasks, 1);
        assert_eq!(ctl.stats().queued_tasks, 3);
        assert!(k3.as_mut().now_or_never().is_none());
        assert!(k4.as_mut().now_or_never().is_none());
        assert!(k5.as_mut().now_or_never().is_none());

        memory.shrink(85);
        monitor.start().unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while ctl.stats().queued_tasks != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(ctl.stats().active_tasks, 4);
        let r3 = k3.now_or_never().unwrap().unwrap();
        let r4 = k4.now_or_never().unwrap().unwrap();
        let r5 = k5.now_or_never().unwrap().unwrap();
        drop(r3);
        drop(r4);
        drop(r5);
        drop(second);
        assert_eq!(ctl.stats().active_tasks, 0);
        assert_eq!(ctl.stats().queued_tasks, 0);
        assert_eq!(ctl.stats().rejected_total, 1);
    }
}
