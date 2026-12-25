use super::task_data::TaskOutcomeTracker;
use crate::{MemoryStatusMonitor, TaskKey, TaskOutcome};
use datafusion::common::{DataFusionError, HashMap, config_err};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex, Once, Weak};
use std::time::Duration;
use tokio::sync::watch;
use uuid::Uuid;

const DEFAULT_SOFT_MAX_ACTIVE_TASKS: usize = 32;
const DEFAULT_HARD_MAX_ACTIVE_TASKS: usize = 64;
const DEFAULT_ADMISSION_WAIT_TIMEOUT: Duration = Duration::from_secs(60);

/// Each active task key occupies one task admission slot.
#[derive(Clone, Debug)]
pub struct WorkerAdmissionConfig {
    /// Soft threshold for normal (non-oldest) queries, in active TaskKey count.
    /// Zero disables the soft admission threshold (hard-only mode).
    pub soft_max_active_tasks: usize,
    /// Absolute hard limit, in active TaskKey count. The oldest query may
    /// exceed the soft limit up to this value. Must be greater than or equal
    /// to `soft_max_active_tasks`; set both limits to zero to disable
    /// task-count admission.
    pub hard_max_active_tasks: usize,
    /// Maximum number of waiting task keys across all queries.
    pub queue_size: usize,
    /// Maximum time one ExecuteTask request may wait for admission.
    pub admission_wait_timeout: Duration,
}

impl Default for WorkerAdmissionConfig {
    fn default() -> Self {
        Self {
            soft_max_active_tasks: DEFAULT_SOFT_MAX_ACTIVE_TASKS,
            hard_max_active_tasks: DEFAULT_HARD_MAX_ACTIVE_TASKS,
            queue_size: 256,
            admission_wait_timeout: DEFAULT_ADMISSION_WAIT_TIMEOUT,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionError {
    QueueFull,
    Timeout,
    TaskFinished,
    Overloaded,
}

impl fmt::Display for AdmissionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::QueueFull => "worker admission queue full",
            Self::Timeout => "worker admission wait timed out",
            Self::TaskFinished => "worker task closed or already finished",
            Self::Overloaded => "worker admission hard limit exceeded",
        })
    }
}

impl std::error::Error for AdmissionError {}

impl From<AdmissionError> for DataFusionError {
    fn from(error: AdmissionError) -> Self {
        match error {
            AdmissionError::TaskFinished => Self::Execution(error.to_string()),
            AdmissionError::QueueFull | AdmissionError::Timeout | AdmissionError::Overloaded => {
                Self::ResourcesExhausted(error.to_string())
            }
        }
    }
}

/// Failure while acquiring a task slot. A task that already failed returns its
/// recorded root error instead of collapsing it into `TaskFinished`.
#[derive(Debug)]
pub(super) enum AcquireError {
    Admission(AdmissionError),
    TaskFailed(Arc<DataFusionError>),
}

impl fmt::Display for AcquireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Admission(err) => err.fmt(f),
            Self::TaskFailed(err) => err.fmt(f),
        }
    }
}

impl From<AdmissionError> for AcquireError {
    fn from(error: AdmissionError) -> Self {
        Self::Admission(error)
    }
}

impl From<AcquireError> for DataFusionError {
    fn from(error: AcquireError) -> Self {
        match error {
            AcquireError::Admission(err) => err.into(),
            AcquireError::TaskFailed(err) => DataFusionError::Shared(err),
        }
    }
}

fn finished_task_error(
    tracker: &TaskOutcomeTracker,
    partition_count: usize,
) -> Option<AcquireError> {
    match tracker.outcome(partition_count) {
        TaskOutcome::Failed(_) => Some(AcquireError::TaskFailed(
            tracker
                .first_error()
                .expect("Failed outcome must retain the first error"),
        )),
        TaskOutcome::Succeeded => Some(AdmissionError::TaskFinished.into()),
        TaskOutcome::Incomplete if tracker.is_closed() => Some(AdmissionError::TaskFinished.into()),
        TaskOutcome::Incomplete => None,
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AdmissionStats {
    pub active_tasks: usize,
    pub queued_tasks: usize,
    /// Highest number of simultaneously active task slots observed so far.
    pub peak_active_tasks: usize,
    /// Requests rejected because the queue was full, their wait timed out, or
    /// they exceeded the hard admission limit.
    pub rejected_total: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct QueryPriority {
    /// Coordinator-assigned query order; smaller is older.
    pub query_seq: u64,
    /// Tie breaker when query_seq is equal; taken from TaskKey.
    pub query_id: Uuid,
}

impl QueryPriority {
    fn new(query_seq: u64, key: TaskKey) -> Self {
        Self {
            query_seq,
            query_id: key.query_id,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AdmissionDecision {
    Admit,
    Wait,
    Reject(AdmissionError),
}

type WaitingSender = watch::Sender<Option<Result<(), AdmissionError>>>;
type WaitingReady = Vec<(WaitingSender, Result<(), AdmissionError>)>;

#[derive(Default)]
struct AdmissionState {
    worker_active: usize,
    per_query_active: HashMap<Uuid, usize>,
    active_queries: BTreeSet<QueryPriority>,
    query_priorities: HashMap<Uuid, QueryPriority>,
    waiting_queries: BTreeMap<QueryPriority, VecDeque<TaskKey>>,
    queued_task_count: usize,
    task_slots: HashMap<TaskKey, TaskSlot>,
    peak_active_tasks: usize,
    rejected_total: u64,
}

enum TaskState {
    // Each request subscribes before releasing the state lock. The sender
    // carries `None` until the task is admitted or rejected.
    Waiting(WaitingSender),
    // Speculative input is running or buffered. The first ExecuteTask
    // takes over this slot without checking memory a second time.
    Sampling,
    Active,
    // Keep the decision until channel teardown. Outstanding reservations
    // from this wait must never roll back a new slot for the same tracker.
    Rejected(AdmissionError),
    Finished,
}

struct TaskSlot {
    // A replacement SetPlan can reuse the same key. Old channel teardown
    // must never close a newer plan or subtract from its reservations.
    owner: Weak<TaskOutcomeTracker>,
    // A task that already started may still hold buffered output that can
    // only be drained by serving another partition range of the same task.
    skip_memory_check: bool,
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
    /// May be constructed before the runtime starts. Use [Self::try_new]
    /// for operator-supplied limits.
    ///
    /// # Panics
    /// Panics when the configured limits are invalid for this worker.
    pub fn new(
        monitor: impl Into<Option<Arc<MemoryStatusMonitor>>>,
        cfg: WorkerAdmissionConfig,
    ) -> Arc<Self> {
        Self::try_new(monitor, cfg).expect("invalid worker admission configuration")
    }

    /// Validate the configured soft/hard task budgets and memory wait budget.
    pub fn try_new(
        monitor: impl Into<Option<Arc<MemoryStatusMonitor>>>,
        cfg: WorkerAdmissionConfig,
    ) -> Result<Arc<Self>, DataFusionError> {
        if cfg.hard_max_active_tasks < cfg.soft_max_active_tasks {
            return config_err!(
                "worker hard task limit ({}) must be greater than or equal to soft task limit ({})",
                cfg.hard_max_active_tasks,
                cfg.soft_max_active_tasks
            );
        }
        let monitor = monitor.into();
        if let Some(monitor) = &monitor {
            let recovery_bound = monitor.recovery_wait_bound();
            if cfg.admission_wait_timeout <= recovery_bound {
                return config_err!(
                    "worker admission_wait_timeout ({:?}) must exceed memory recovery bound ({:?} = cooldown + 2 * sample_interval)",
                    cfg.admission_wait_timeout,
                    recovery_bound
                );
            }
        }
        Ok(Arc::new(Self {
            monitor,
            watcher: Once::new(),
            cfg,
            state: Mutex::new(AdmissionState::default()),
        }))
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
            queued_tasks: state.queued_task_count,
            peak_active_tasks: state.peak_active_tasks,
            rejected_total: state.rejected_total,
        }
    }

    fn memory_allows_admission(&self) -> bool {
        self.monitor
            .as_ref()
            .is_none_or(|monitor| monitor.check_admission_memory())
    }

    fn soft_limit_reached(&self, state: &AdmissionState) -> bool {
        self.cfg.soft_max_active_tasks != 0 && state.worker_active >= self.cfg.soft_max_active_tasks
    }

    fn hard_limit_reached(&self, state: &AdmissionState) -> bool {
        self.cfg.hard_max_active_tasks != 0 && state.worker_active >= self.cfg.hard_max_active_tasks
    }

    fn decide_admission(
        &self,
        state: &AdmissionState,
        priority: QueryPriority,
        skip_memory_check: bool,
        from_waiting_queue: bool,
    ) -> AdmissionDecision {
        if !skip_memory_check && !self.memory_allows_admission() {
            return AdmissionDecision::Wait;
        }

        // A newly arriving query may precede both local sets.
        let oldest = state.active_queries.first().is_none_or(|p| priority <= *p)
            && state
                .waiting_queries
                .keys()
                .next()
                .is_none_or(|p| priority <= *p);
        let hard_reached = self.hard_limit_reached(state);
        if oldest {
            // Waiting for a slot held by this query's downstream tasks
            // could block the entire pipeline.
            if hard_reached {
                return AdmissionDecision::Reject(AdmissionError::Overloaded);
            }
        } else if self.soft_limit_reached(state)
            || hard_reached
            || (!from_waiting_queue && !state.waiting_queries.is_empty())
        {
            return AdmissionDecision::Wait;
        }
        AdmissionDecision::Admit
    }

    fn register_query_priority(
        state: &mut AdmissionState,
        key: TaskKey,
        priority: QueryPriority,
    ) -> Result<(), AdmissionError> {
        match state.query_priorities.get(&key.query_id).copied() {
            Some(existing) if existing.query_seq != priority.query_seq => {
                Err(AdmissionError::TaskFinished)
            }
            Some(_) => Ok(()),
            None => {
                state.query_priorities.insert(key.query_id, priority);
                Ok(())
            }
        }
    }

    fn cleanup_query_priority(state: &mut AdmissionState, query_id: Uuid) {
        let Some(priority) = state.query_priorities.get(&query_id).copied() else {
            return;
        };
        if state.per_query_active.get(&query_id).copied().unwrap_or(0) == 0
            && !state.waiting_queries.contains_key(&priority)
        {
            state.query_priorities.remove(&query_id);
        }
    }

    fn priority_for_key(state: &AdmissionState, key: TaskKey) -> Option<QueryPriority> {
        state
            .query_priorities
            .get(&key.query_id)
            .copied()
            .or_else(|| {
                state
                    .waiting_queries
                    .iter()
                    .find_map(|(priority, queue)| queue.contains(&key).then_some(*priority))
            })
    }

    fn activate_task(state: &mut AdmissionState, key: TaskKey, priority: QueryPriority) {
        state.worker_active += 1;
        state.peak_active_tasks = state.peak_active_tasks.max(state.worker_active);
        *state.per_query_active.entry(key.query_id).or_default() += 1;
        state.active_queries.insert(priority);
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
            if let Some(priority) = state.query_priorities.get(&key.query_id).copied() {
                state.active_queries.remove(&priority);
            }
        }
        Self::cleanup_query_priority(state, key.query_id);
    }

    fn remove_waiter(state: &mut AdmissionState, key: TaskKey, priority: QueryPriority) {
        let mut removed = false;
        let mut empty = false;
        if let Some(queue) = state.waiting_queries.get_mut(&priority) {
            if let Some(position) = queue.iter().position(|queued| *queued == key) {
                queue.remove(position);
                removed = true;
            }
            empty = queue.is_empty();
        }
        if removed {
            state.queued_task_count = state.queued_task_count.saturating_sub(1);
        }
        if empty {
            state.waiting_queries.remove(&priority);
        }
        if removed {
            Self::cleanup_query_priority(state, key.query_id);
        }
    }

    fn send_ready(ready: WaitingReady) {
        for (result_tx, result) in ready {
            let _ = result_tx.send(Some(result));
        }
    }

    // Planning must not wait for a permit held by another sampler whose
    // output can only be consumed once planning has completed.
    pub(super) fn try_acquire_sampling(
        &self,
        key: TaskKey,
        query_seq: u64,
        tracker: &Arc<TaskOutcomeTracker>,
    ) -> bool {
        let priority = QueryPriority::new(query_seq, key);
        let mut state = self.state.lock().unwrap();
        // Sampling is speculative. Keep the space above soft for execution,
        // even when this sampler belongs to the oldest query.
        if tracker.is_closed()
            || state.task_slots.contains_key(&key)
            || !state.waiting_queries.is_empty()
            || self.soft_limit_reached(&state)
            || self.hard_limit_reached(&state)
            || !self.memory_allows_admission()
            || Self::register_query_priority(&mut state, key, priority).is_err()
        {
            return false;
        }
        Self::activate_task(&mut state, key, priority);
        state.task_slots.insert(
            key,
            TaskSlot {
                owner: Arc::downgrade(tracker),
                skip_memory_check: false,
                streams: 0,
                state: TaskState::Sampling,
            },
        );
        true
    }

    pub(super) async fn acquire(
        self: &Arc<Self>,
        key: TaskKey,
        query_seq: u64,
        tracker: Arc<TaskOutcomeTracker>,
        partition_count: usize,
        stream_count: usize,
    ) -> Result<StreamReservation, AcquireError> {
        debug_assert!(stream_count > 0);
        self.ensure_memory_watcher();
        let priority = QueryPriority::new(query_seq, key);
        let skip_memory_check = tracker.was_started();

        let receiver = {
            let mut state = self.state.lock().unwrap();
            if let Some(error) = finished_task_error(&tracker, partition_count) {
                return Err(error);
            }
            if let Some(slot) = state.task_slots.get_mut(&key) {
                if !slot.belongs_to(&tracker) {
                    return Err(AdmissionError::TaskFinished.into());
                }
                let rx = match &slot.state {
                    TaskState::Rejected(err) => return Err((*err).into()),
                    TaskState::Finished => return Err(AdmissionError::TaskFinished.into()),
                    TaskState::Waiting(result_tx) => Some(result_tx.subscribe()),
                    TaskState::Sampling => {
                        slot.state = TaskState::Active;
                        None
                    }
                    TaskState::Active => None,
                };
                slot.streams += stream_count;
                rx
            } else {
                Self::register_query_priority(&mut state, key, priority)?;
                let (slot_state, rx) =
                    match self.decide_admission(&state, priority, skip_memory_check, false) {
                        AdmissionDecision::Admit => {
                            Self::activate_task(&mut state, key, priority);
                            (TaskState::Active, None)
                        }
                        AdmissionDecision::Reject(err) => {
                            state.rejected_total += 1;
                            Self::cleanup_query_priority(&mut state, key.query_id);
                            return Err(err.into());
                        }
                        AdmissionDecision::Wait => {
                            if self.cfg.queue_size == 0
                                || state.queued_task_count >= self.cfg.queue_size
                            {
                                state.rejected_total += 1;
                                Self::cleanup_query_priority(&mut state, key.query_id);
                                return Err(AdmissionError::QueueFull.into());
                            }
                            let (result_tx, rx) = watch::channel(None);
                            state
                                .waiting_queries
                                .entry(priority)
                                .or_default()
                                .push_back(key);
                            state.queued_task_count += 1;
                            (TaskState::Waiting(result_tx), Some(rx))
                        }
                    };
                state.task_slots.insert(
                    key,
                    TaskSlot {
                        owner: Arc::downgrade(&tracker),
                        skip_memory_check,
                        streams: stream_count,
                        state: slot_state,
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
            let timed = tokio::time::timeout(self.cfg.admission_wait_timeout, async {
                rx.wait_for(Option::is_some).await.map(|value| *value)
            })
            .await;
            match timed {
                Ok(Ok(Some(Ok(())))) => {}
                Ok(Ok(Some(Err(err)))) => return Err(err.into()),
                Ok(Ok(None)) | Ok(Err(_)) => return Err(AdmissionError::TaskFinished.into()),
                Err(_) => match *rx.borrow() {
                    Some(Ok(())) => {}
                    Some(Err(err)) => return Err(err.into()),
                    None => self.resolve_timeout(&reservation.task)?,
                },
            }
            // The task may have failed or closed after the queue was drained
            // but before this future received its notification.
            if let Some(error) =
                finished_task_error(&reservation.task.tracker, reservation.task.partition_count)
            {
                return Err(error);
            }
        }
        reservation.task.tracker.mark_started();
        Ok(reservation)
    }

    // drain_waiters schedules under the lock and sends notifications later.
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
            TaskState::Rejected(err) => Err(err),
            TaskState::Finished | TaskState::Sampling => Err(AdmissionError::TaskFinished),
            TaskState::Waiting(_) => {
                // Drop rolls back only this request's registered streams.
                state.rejected_total += 1;
                Err(AdmissionError::Timeout)
            }
        }
    }

    fn drain_waiters(&self) {
        let ready = {
            let mut state = self.state.lock().unwrap();
            self.schedule_waiting(&mut state)
        };
        Self::send_ready(ready);
    }

    // Return the senders so wakeups always happen outside the state lock.
    fn schedule_waiting(&self, state: &mut AdmissionState) -> WaitingReady {
        let mut ready = Vec::new();
        while let Some(priority) = state.waiting_queries.keys().next().copied() {
            while let Some(key) = state.waiting_queries[&priority].front().copied() {
                let skip_memory_check = state
                    .task_slots
                    .get(&key)
                    .is_some_and(|slot| slot.skip_memory_check);
                let result = match self.decide_admission(state, priority, skip_memory_check, true) {
                    AdmissionDecision::Admit => Ok(()),
                    AdmissionDecision::Wait => return ready,
                    AdmissionDecision::Reject(err) => Err(err),
                };
                state
                    .waiting_queries
                    .get_mut(&priority)
                    .unwrap()
                    .pop_front();
                state.queued_task_count -= 1;
                let slot = state
                    .task_slots
                    .get_mut(&key)
                    .expect("queued task has a slot");
                let next = match result {
                    Ok(()) => TaskState::Active,
                    Err(err) => {
                        slot.streams = 0;
                        TaskState::Rejected(err)
                    }
                };
                let TaskState::Waiting(tx) = std::mem::replace(&mut slot.state, next) else {
                    unreachable!("only waiting tasks are queued");
                };
                if result.is_ok() {
                    Self::activate_task(state, key, priority);
                } else {
                    state.rejected_total += 1;
                }
                ready.push((tx, result));
            }
            state.waiting_queries.remove(&priority);
            Self::cleanup_query_priority(state, priority.query_id);
        }
        ready
    }

    // Both unbuilt reservations and built streams own part of the same count.
    // Only the transition to zero can return a task slot.
    fn release_streams(&self, task: &AdmittedTask, count: usize) {
        let key = task.key;
        let mut state = self.state.lock().unwrap();
        let mut remove_slot = false;
        let release_action = {
            let Some(slot) = state.task_slots.get_mut(&key) else {
                return;
            };
            if !slot.belongs_to(&task.tracker)
                || matches!(slot.state, TaskState::Finished | TaskState::Rejected(_))
            {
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
                ReleaseAction::Waiting
            } else {
                remove_slot = task.tracker.is_closed()
                    || matches!(
                        task.tracker.outcome(task.partition_count),
                        TaskOutcome::Incomplete
                    );
                if !remove_slot {
                    slot.state = TaskState::Finished;
                }
                ReleaseAction::Active
            }
        };
        if remove_slot {
            // An idle, incomplete task can accept a later partition range.
            state.task_slots.remove(&key);
        }
        match release_action {
            ReleaseAction::Waiting => {
                if let Some(priority) = Self::priority_for_key(&state, key) {
                    Self::remove_waiter(&mut state, key, priority);
                }
                state.task_slots.remove(&key);
                let ready = self.schedule_waiting(&mut state);
                drop(state);
                Self::send_ready(ready);
            }
            ReleaseAction::Active => {
                Self::deactivate_task(&mut state, key);
                let ready = self.schedule_waiting(&mut state);
                drop(state);
                Self::send_ready(ready);
            }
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
        let action = match &slot.state {
            TaskState::Active => return, // outstanding guards own the final release
            TaskState::Sampling => RemoveAction::Sampling,
            TaskState::Waiting(_) => RemoveAction::Waiting,
            TaskState::Finished | TaskState::Rejected(_) => RemoveAction::Finished,
        };
        match action {
            RemoveAction::Sampling => Self::deactivate_task(&mut state, key),
            RemoveAction::Waiting => {
                if let Some(priority) = Self::priority_for_key(&state, key) {
                    Self::remove_waiter(&mut state, key, priority);
                }
            }
            RemoveAction::Finished => {}
        }
        let removed = state.task_slots.remove(&key);
        Self::cleanup_query_priority(&mut state, key.query_id);
        let ready = self.schedule_waiting(&mut state);
        drop(state);
        drop(removed);
        Self::send_ready(ready);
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

enum ReleaseAction {
    Waiting,
    Active,
}

enum RemoveAction {
    Sampling,
    Waiting,
    Finished,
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

    fn monitor(pool: Arc<dyn MemoryPool>) -> Arc<MemoryStatusMonitor> {
        MemoryStatusMonitor::new(
            pool,
            100,
            Duration::from_millis(10),
            MemoryMonitorConfig {
                cooldown: Duration::from_millis(10),
                pod_memory_limit_bytes: Some(u64::MAX),
                ..Default::default()
            },
        )
    }

    fn controller_with_monitor(
        monitor: Option<Arc<MemoryStatusMonitor>>,
        soft: usize,
        hard: usize,
    ) -> Arc<WorkerAdmissionController> {
        WorkerAdmissionController::new(
            monitor,
            WorkerAdmissionConfig {
                soft_max_active_tasks: soft,
                hard_max_active_tasks: hard,
                ..Default::default()
            },
        )
    }

    fn controller(soft: usize, hard: usize) -> Arc<WorkerAdmissionController> {
        controller_with_monitor(None, soft, hard)
    }

    #[test]
    fn construction_does_not_require_a_tokio_runtime() {
        let ctl = controller(0, 0);
        assert!(!ctl.watcher.is_completed());
        assert_eq!(ctl.stats(), AdmissionStats::default());
    }

    #[test]
    fn hard_limit_must_not_be_below_soft_limit() {
        let invalid = WorkerAdmissionConfig {
            soft_max_active_tasks: 4,
            hard_max_active_tasks: 3,
            ..Default::default()
        };
        assert!(WorkerAdmissionController::try_new(None, invalid).is_err());

        let equal = WorkerAdmissionConfig {
            soft_max_active_tasks: 2,
            hard_max_active_tasks: 2,
            ..Default::default()
        };
        assert!(WorkerAdmissionController::try_new(None, equal).is_ok());
    }

    #[tokio::test]
    async fn hard_limit_rejects_only_the_oldest_and_preserves_younger_waiters() {
        let ctl = controller(1, 2);
        let first = ctl
            .acquire(key(1, 0), 1, Default::default(), 1, 1)
            .await
            .unwrap();
        let mut q2 = Box::pin(ctl.acquire(key(2, 0), 2, Default::default(), 1, 1));
        assert!(q2.as_mut().now_or_never().is_none());

        let second = ctl
            .acquire(key(1, 1), 1, Default::default(), 1, 1)
            .await
            .unwrap();
        assert!(matches!(
            ctl.acquire(key(1, 2), 1, Default::default(), 1, 1).await,
            Err(AcquireError::Admission(AdmissionError::Overloaded))
        ));
        let mut q3 = Box::pin(ctl.acquire(key(3, 0), 3, Default::default(), 1, 1));
        assert!(q3.as_mut().now_or_never().is_none());
        // A memory sample can trigger a rescan while all slots are occupied.
        ctl.drain_waiters();
        assert_eq!(ctl.stats().queued_tasks, 2);
        assert_eq!(ctl.stats().rejected_total, 1);

        drop(first);
        assert!(q2.as_mut().now_or_never().is_none());
        drop(second);
        let q2 = q2.now_or_never().unwrap().unwrap();
        assert!(q3.as_mut().now_or_never().is_none());
        drop(q2);
        drop(q3.now_or_never().unwrap().unwrap());
        assert_eq!(ctl.stats().active_tasks, 0);
    }

    #[tokio::test]
    async fn older_query_arriving_late_bypasses_soft_even_with_a_waiter() {
        let ctl = controller(1, 2);
        let active = ctl
            .acquire(key(1, 0), 2, Default::default(), 1, 1)
            .await
            .unwrap();
        let mut younger = Box::pin(ctl.acquire(key(2, 0), 3, Default::default(), 1, 1));
        assert!(younger.as_mut().now_or_never().is_none());
        // The largest UUID arrives last but has the oldest coordinator sequence.
        let oldest = ctl
            .acquire(key(3, 0), 1, Default::default(), 1, 1)
            .now_or_never()
            .expect("oldest query must not queue")
            .unwrap();
        assert_eq!(ctl.stats().active_tasks, 2);
        drop(oldest);
        assert!(younger.as_mut().now_or_never().is_none());
        drop(active);
        drop(younger.now_or_never().unwrap().unwrap());
        assert_eq!(ctl.stats().active_tasks, 0);
        assert_eq!(ctl.stats().queued_tasks, 0);
    }

    #[tokio::test]
    async fn waiting_queue_prefers_older_query_over_arrival_order() {
        let ctl = controller(1, 4);
        let active = ctl
            .acquire(key(1, 0), 1, Default::default(), 1, 1)
            .await
            .unwrap();
        // The younger query arrives first and also sorts first by UUID.
        let mut q3 = Box::pin(ctl.acquire(key(2, 0), 3, Default::default(), 1, 1));
        assert!(q3.as_mut().now_or_never().is_none());
        let mut q2_first = Box::pin(ctl.acquire(key(3, 0), 2, Default::default(), 1, 1));
        let mut q2_second = Box::pin(ctl.acquire(key(3, 1), 2, Default::default(), 1, 1));
        assert!(q2_first.as_mut().now_or_never().is_none());
        assert!(q2_second.as_mut().now_or_never().is_none());
        assert_eq!(ctl.stats().queued_tasks, 3);

        drop(active);
        let first = q2_first.now_or_never().unwrap().unwrap();
        let second = q2_second.now_or_never().unwrap().unwrap();
        assert!(q3.as_mut().now_or_never().is_none());
        assert_eq!(ctl.stats().active_tasks, 2);
        drop(first);
        drop(second);
        let third = q3.now_or_never().unwrap().unwrap();
        assert_eq!(ctl.stats().active_tasks, 1);
        drop(third);
        let stats = ctl.stats();
        assert_eq!(stats.active_tasks, 0);
        assert_eq!(stats.queued_tasks, 0);
        assert_eq!(stats.rejected_total, 0);
        assert_eq!(stats.peak_active_tasks, 2);
    }

    #[tokio::test]
    async fn rejected_waiter_cannot_roll_back_a_replacement_slot() {
        let ctl = controller(1, 2);
        let active = ctl
            .acquire(key(1, 0), 1, Default::default(), 1, 1)
            .await
            .unwrap();
        let mut first = Box::pin(ctl.acquire(key(2, 0), 2, Default::default(), 1, 1));
        let mut second = Box::pin(ctl.acquire(key(2, 1), 2, Default::default(), 1, 1));
        let task = key(2, 2);
        let tracker = Arc::new(TaskOutcomeTracker::default());
        let mut rejected = Box::pin(ctl.acquire(task, 2, tracker.clone(), 1, 1));
        assert!(first.as_mut().now_or_never().is_none());
        assert!(second.as_mut().now_or_never().is_none());
        assert!(rejected.as_mut().now_or_never().is_none());

        // Query 2 becomes oldest. Its first two tasks fill the hard limit.
        drop(active);
        let first = first.now_or_never().unwrap().unwrap();
        let second = second.now_or_never().unwrap().unwrap();
        drop(first);
        // Capacity returned before the rejected request received its error.
        assert!(matches!(
            ctl.acquire(task, 2, tracker.clone(), 1, 1).await,
            Err(AcquireError::Admission(AdmissionError::Overloaded))
        ));
        ctl.remove_task(task, &tracker);
        let replacement = ctl
            .acquire(task, 2, Default::default(), 1, 1)
            .await
            .unwrap();
        assert!(matches!(
            rejected.await,
            Err(AcquireError::Admission(AdmissionError::Overloaded))
        ));
        assert_eq!(ctl.stats().active_tasks, 2);
        drop(replacement);
        drop(second);
        assert_eq!(ctl.stats().active_tasks, 0);
    }

    #[tokio::test]
    async fn timeout_and_dropped_future_clean_waiting_queue() {
        let ctl = WorkerAdmissionController::new(
            None,
            WorkerAdmissionConfig {
                soft_max_active_tasks: 1,
                hard_max_active_tasks: 2,
                admission_wait_timeout: Duration::from_millis(5),
                ..Default::default()
            },
        );
        let first = ctl
            .acquire(key(1, 0), 1, Default::default(), 1, 1)
            .await
            .unwrap();
        let tracker = Arc::new(TaskOutcomeTracker::default());
        let mut waiting = Box::pin(ctl.acquire(key(2, 0), 2, tracker.clone(), 2, 1));
        assert!(waiting.as_mut().now_or_never().is_none());
        match ctl.acquire(key(2, 0), 2, tracker, 2, 1).await {
            Ok(_) => panic!("waiting task must time out"),
            Err(err) => assert!(matches!(
                err,
                AcquireError::Admission(AdmissionError::Timeout)
            )),
        }
        assert_eq!(ctl.stats().queued_tasks, 1);
        drop(waiting);
        assert_eq!(ctl.stats().queued_tasks, 0);
        assert_eq!(ctl.stats().rejected_total, 1);
        drop(first);
        assert_eq!(ctl.stats().active_tasks, 0);
    }

    #[tokio::test]
    async fn queued_task_can_be_shared_by_another_request() {
        let ctl = controller(1, 2);
        let first = ctl
            .acquire(key(1, 0), 1, Default::default(), 1, 1)
            .await
            .unwrap();
        let tracker = Arc::new(TaskOutcomeTracker::default());
        let mut a = Box::pin(ctl.acquire(key(2, 0), 2, tracker.clone(), 1, 1));
        assert!(a.as_mut().now_or_never().is_none());
        let mut b = Box::pin(ctl.acquire(key(2, 0), 2, tracker, 1, 1));
        assert!(b.as_mut().now_or_never().is_none());
        assert_eq!(ctl.stats().queued_tasks, 1);
        drop(first);
        let a = a.now_or_never().unwrap().unwrap();
        let b = b.now_or_never().unwrap().unwrap();
        assert_eq!(ctl.stats().active_tasks, 1);
        assert_eq!(ctl.stats().queued_tasks, 0);
        drop(a);
        drop(b);
        let stats = ctl.stats();
        assert_eq!(stats.active_tasks, 0);
        assert_eq!(stats.queued_tasks, 0);
        assert_eq!(stats.rejected_total, 0);
        assert_eq!(stats.peak_active_tasks, 1);
    }

    #[test]
    fn admission_wait_timeout_must_outlast_memory_recovery_bound() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let monitor = MemoryStatusMonitor::new(
            pool,
            100,
            Duration::from_millis(10),
            MemoryMonitorConfig {
                cooldown: Duration::from_millis(100),
                pod_memory_limit_bytes: Some(u64::MAX),
                ..Default::default()
            },
        );
        let bound = monitor.recovery_wait_bound();
        assert_eq!(bound, Duration::from_millis(120));

        let too_short = WorkerAdmissionConfig {
            admission_wait_timeout: bound,
            ..Default::default()
        };
        assert!(WorkerAdmissionController::try_new(Some(Arc::clone(&monitor)), too_short).is_err());

        let sufficient = WorkerAdmissionConfig {
            admission_wait_timeout: bound + Duration::from_millis(1),
            ..Default::default()
        };
        assert!(WorkerAdmissionController::try_new(Some(monitor), sufficient).is_ok());
    }

    #[tokio::test]
    async fn memory_recovery_waits_through_overloaded_cooldown_and_normal() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let memory = MemoryConsumer::new("pressure").register(&pool);
        let monitor = MemoryStatusMonitor::new(
            Arc::clone(&pool),
            100,
            Duration::from_millis(10),
            MemoryMonitorConfig {
                cooldown: Duration::from_millis(80),
                pod_memory_limit_bytes: Some(u64::MAX),
                ..Default::default()
            },
        );
        monitor.start().unwrap();
        memory.try_grow(90).unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        while monitor.latest().memory_state != crate::MemoryPressureState::Overloaded {
            assert!(
                tokio::time::Instant::now() < deadline,
                "monitor did not enter Overloaded: {:?}",
                monitor.latest().memory_state
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let ctl = WorkerAdmissionController::new(
            Some(Arc::clone(&monitor)),
            WorkerAdmissionConfig {
                soft_max_active_tasks: 1,
                hard_max_active_tasks: 2,
                admission_wait_timeout: Duration::from_millis(500),
                ..Default::default()
            },
        );
        let mut waiting = Box::pin(ctl.acquire(key(1, 0), 1, Default::default(), 1, 1));
        assert!(waiting.as_mut().now_or_never().is_none());
        assert_eq!(ctl.stats().queued_tasks, 1);

        memory.shrink(90);
        let acquisition = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("memory recovery did not wake waiter")
            .expect("waiter should be admitted after cooldown");
        assert!(
            matches!(
                monitor.latest().memory_state,
                crate::MemoryPressureState::Normal
            ),
            "waiter returned before monitor reached Normal"
        );
        assert_eq!(ctl.stats().active_tasks, 1);
        drop(acquisition);
        assert_eq!(ctl.stats().active_tasks, 0);
    }

    #[tokio::test]
    async fn started_task_readmission_skips_memory_check() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let memory = MemoryConsumer::new("buffered-output").register(&pool);
        let monitor = monitor(Arc::clone(&pool));
        let ctl = controller_with_monitor(Some(monitor), 1, 2);
        let tracker = Arc::new(TaskOutcomeTracker::default());
        let task = key(1, 0);

        // First range starts the task, then releases the slot while the task
        // is still incomplete.
        let first = ctl
            .acquire(task, 1, Arc::clone(&tracker), 2, 1)
            .await
            .unwrap();
        assert!(tracker.was_started());
        drop(first);
        assert_eq!(ctl.stats().active_tasks, 0);
        assert!(!ctl.state.lock().unwrap().task_slots.contains_key(&task));

        // Simulate buffered output from this started task holding most of the
        // worker memory pool. Re-admission of the same task must still be able
        // to drain it.
        memory.try_grow(90).unwrap();
        let resumed = ctl
            .acquire(task, 1, Arc::clone(&tracker), 2, 1)
            .await
            .expect("a started task must not be blocked by its own buffered memory");
        assert_eq!(ctl.stats().active_tasks, 1);
        drop(resumed);
        assert_eq!(ctl.stats().active_tasks, 0);

        // A new task is still subject to the memory check.
        let mut other = Box::pin(ctl.acquire(key(2, 0), 2, Default::default(), 2, 1));
        assert!(other.as_mut().now_or_never().is_none());
        assert_eq!(ctl.stats().queued_tasks, 1);
        drop(other);
        assert_eq!(ctl.stats().queued_tasks, 0);
        memory.shrink(90);
    }

    #[tokio::test]
    async fn new_requests_and_sampling_do_not_bypass_waiting_queue() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let memory = MemoryConsumer::new("pressure").register(&pool);
        let monitor = monitor(Arc::clone(&pool));
        let ctl = controller_with_monitor(Some(monitor), 1, 2);
        memory.try_grow(90).unwrap();

        let mut older = Box::pin(ctl.acquire(key(1, 0), 1, Default::default(), 1, 1));
        assert!(older.as_mut().now_or_never().is_none());
        assert_eq!(ctl.stats().queued_tasks, 1);

        // Memory is live-available again, but the watcher has not drained the queue yet.
        memory.shrink(90);
        let mut newer = Box::pin(ctl.acquire(key(2, 0), 2, Default::default(), 1, 1));
        assert!(
            newer.as_mut().now_or_never().is_none(),
            "new request must not bypass the already queued waiter"
        );
        assert_eq!(ctl.stats().queued_tasks, 2);
        assert!(!ctl.try_acquire_sampling(key(3, 0), 3, &Arc::new(TaskOutcomeTracker::default())));

        ctl.drain_waiters();
        let older_reservation = older.now_or_never().unwrap().unwrap();
        assert!(
            newer.as_mut().now_or_never().is_none(),
            "older waiter must be admitted before newer waiter"
        );
        drop(older_reservation);
        let newer_reservation = newer.now_or_never().unwrap().unwrap();
        drop(newer_reservation);
        let stats = ctl.stats();
        assert_eq!(stats.active_tasks, 0);
        assert_eq!(stats.queued_tasks, 0);
    }

    #[tokio::test]
    async fn live_pool_pressure_waits_until_normal_sample() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let memory = MemoryConsumer::new("test").register(&pool);
        let monitor = monitor(pool);
        let ctl = controller_with_monitor(Some(monitor.clone()), 0, 0);
        memory.try_grow(85).unwrap();
        let mut waiting = Box::pin(ctl.acquire(key(1, 0), 1, Default::default(), 1, 1));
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
        let stats = ctl.stats();
        assert_eq!(stats.active_tasks, 0);
        assert_eq!(stats.queued_tasks, 0);
        assert_eq!(stats.rejected_total, 0);
        assert_eq!(stats.peak_active_tasks, 1);
    }

    #[tokio::test]
    async fn channel_close_releases_sampling_slot() {
        let ctl = controller(1, 2);
        let tracker = Arc::new(TaskOutcomeTracker::default());
        assert!(ctl.try_acquire_sampling(key(1, 0), 1, &tracker));
        assert_eq!(ctl.stats().active_tasks, 1);
        let channel = ctl.watch_task(key(1, 0), &tracker);
        drop(channel);
        let stats = ctl.stats();
        assert_eq!(stats.active_tasks, 0);
        assert_eq!(stats.queued_tasks, 0);
        assert_eq!(stats.rejected_total, 0);
        assert_eq!(stats.peak_active_tasks, 1);
    }

    #[tokio::test]
    async fn early_drop_releases_active_slot_and_errors_retain_until_guards_drop() {
        let ctl = controller(0, 0);
        let tracker = Arc::new(TaskOutcomeTracker::default());
        let task = key(1, 0);
        let mut request = ctl.acquire(task, 1, tracker.clone(), 2, 1).await.unwrap();
        let early = tracker.track(0, stream::pending(), request.take_stream());
        drop(early);
        assert_eq!(ctl.stats().active_tasks, 0);
        assert!(matches!(tracker.outcome(2), TaskOutcome::Incomplete));
        for partition in [0, 1] {
            let mut other = ctl.acquire(task, 1, tracker.clone(), 2, 1).await.unwrap();
            let mut output = tracker
                .track(partition, stream::empty(), other.take_stream())
                .boxed();
            assert!(output.next().await.is_none());
            assert_eq!(ctl.stats().active_tasks, 0);
        }
        assert!(matches!(tracker.outcome(2), TaskOutcome::Succeeded));
        assert!(matches!(
            ctl.acquire(task, 1, tracker.clone(), 2, 1).await,
            Err(AcquireError::Admission(AdmissionError::TaskFinished))
        ));
        ctl.remove_task(task, &tracker);
        assert!(ctl.state.lock().unwrap().task_slots.is_empty());
    }

    #[tokio::test]
    async fn failed_task_requests_return_root_error() {
        let ctl = controller(0, 0);
        let tracker = Arc::new(TaskOutcomeTracker::default());
        let task = key(1, 0);
        let mut request = ctl.acquire(task, 1, tracker.clone(), 2, 2).await.unwrap();
        let failed = stream::iter([Err(DataFusionError::Execution("root cause".into()))]);
        let mut output = tracker.track(0, failed, request.take_stream()).boxed();
        let second = request.take_stream().unwrap();
        drop(request);
        let _ = output.next().await.unwrap().unwrap_err();
        assert!(matches!(tracker.outcome(2), TaskOutcome::Failed(_)));

        match ctl.acquire(task, 1, tracker.clone(), 2, 1).await {
            Err(AcquireError::TaskFailed(err)) => {
                assert!(
                    err.to_string().contains("root cause"),
                    "unexpected root error: {err}"
                );
            }
            Ok(_) => panic!("expected root error, got a reservation"),
            Err(other) => panic!("expected root error, got {other:?}"),
        }
        drop(second);
    }

    #[tokio::test]
    async fn waiting_request_returns_root_error_if_task_fails_while_queued() {
        let ctl = controller(1, 2);
        let active = ctl
            .acquire(key(1, 0), 1, Default::default(), 1, 1)
            .await
            .unwrap();
        let tracker = Arc::new(TaskOutcomeTracker::default());
        let task = key(2, 0);
        let mut waiting = Box::pin(ctl.acquire(task, 2, Arc::clone(&tracker), 2, 1));
        assert!(waiting.as_mut().now_or_never().is_none());
        assert_eq!(ctl.stats().queued_tasks, 1);
        tracker.record_error(DataFusionError::Execution("root cause".into()));

        drop(active);
        match waiting.now_or_never() {
            Some(Err(AcquireError::TaskFailed(err))) => {
                assert!(
                    err.to_string().contains("root cause"),
                    "unexpected root error: {err}"
                );
            }
            Some(Ok(_)) => panic!("expected root error, got a reservation"),
            Some(Err(other)) => panic!("expected root error after queue wake, got {other:?}"),
            None => panic!("expected queued request to wake after active release"),
        }
        assert_eq!(ctl.stats().active_tasks, 0);
        assert_eq!(ctl.stats().queued_tasks, 0);
    }

    #[tokio::test]
    async fn stream_error_closes_task_and_other_stream_retains_slot() {
        let ctl = controller(0, 0);
        let tracker = Arc::new(TaskOutcomeTracker::default());
        let task = key(1, 0);
        let mut request = ctl.acquire(task, 1, tracker.clone(), 3, 3).await.unwrap();
        let failed = stream::iter([Err(DataFusionError::Execution("failed".into()))]);
        let mut output = tracker.track(0, failed, request.take_stream()).boxed();
        let second = request.take_stream().unwrap();
        drop(request);
        assert!(output.next().await.unwrap().is_err());
        drop(output);
        assert!(matches!(tracker.outcome(3), TaskOutcome::Failed(_)));
        match ctl.acquire(task, 1, tracker, 3, 1).await {
            Err(AcquireError::TaskFailed(err)) => {
                assert!(
                    err.to_string().contains("failed"),
                    "unexpected root error: {err}"
                );
            }
            Ok(_) => panic!("expected root error, got a reservation"),
            Err(other) => panic!("expected root error, got {other:?}"),
        }
        assert_eq!(ctl.stats().active_tasks, 1);
        drop(second);
        assert_eq!(ctl.stats().active_tasks, 0);
    }
}
