use datafusion::execution::memory_pool::MemoryPool;
use futures::stream::{self, BoxStream};
use std::fmt;
use std::fs;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;
use tokio::time;

/// Configuration for the worker memory pressure monitor.
#[derive(Debug, Clone)]
pub struct MemoryMonitorConfig {
    /// Any available memory ratio at or above this threshold enters Overloaded.
    pub threshold: f64,
    /// How long all available ratios must stay below the threshold before Cooldown
    /// returns to Normal.
    pub cooldown: Duration,
    /// Explicit pod memory limit override in bytes. `None` reads the cgroup limit at startup.
    pub pod_memory_limit_bytes: Option<u64>,
}

impl Default for MemoryMonitorConfig {
    fn default() -> Self {
        Self {
            threshold: 0.85,
            cooldown: Duration::from_secs(30),
            pod_memory_limit_bytes: None,
        }
    }
}

/// Worker memory pressure state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryPressureState {
    /// Memory usage is within limits; new tasks may be admitted.
    Normal,
    /// Any available memory ratio is at or above the threshold; no new tasks.
    Overloaded,
    /// Ratios dropped below the threshold but the cooldown period has not elapsed;
    /// no new tasks.
    Cooldown,
}

/// Snapshot of worker memory usage published by [`MemoryStatusMonitor`].
#[derive(Debug, Clone)]
pub struct MemorySnapshot {
    /// Sample sequence, or worker-wide status frame sequence on a subscription.
    pub seq: u64,
    /// Sample time as worker-local Unix milliseconds.
    pub sampled_at_unix_ms: u64,
    /// DataFusion memory pool usage ratio, if the pool has a finite limit.
    pub pool_ratio: Option<f64>,
    /// Process RSS relative to the pod memory limit, if both are known.
    pub rss_ratio: Option<f64>,
    /// Memory pressure state derived from the sampled ratios.
    pub memory_state: MemoryPressureState,
}

struct MonitorState {
    snapshot: Arc<MemorySnapshot>,
    entered_cooldown_at: Option<Instant>,
}

/// Worker process-wide memory pressure monitor.
///
/// Samples the shared execution memory pool and process RSS on its own thread and
/// publishes memory snapshots through a watch channel.
pub struct MemoryStatusMonitor {
    pool: Arc<dyn MemoryPool>,
    pool_limit_bytes: u64,
    pod_limit_bytes: Option<u64>,
    cfg: MemoryMonitorConfig,
    sample_interval: Duration,
    state: Mutex<MonitorState>,
    latest_tx: watch::Sender<Arc<MemorySnapshot>>,
    /// Monotonic across all status streams and reconnects.
    status_seq: Arc<AtomicU64>,
    /// Set on drop so the sampling thread wakes immediately instead of sleeping
    /// through the rest of its interval.
    stop: Arc<(Mutex<bool>, Condvar)>,
}

impl fmt::Debug for MemoryStatusMonitor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryStatusMonitor")
            .field("pool_limit_bytes", &self.pool_limit_bytes)
            .field("pod_limit_bytes", &self.pod_limit_bytes)
            .field("cfg", &self.cfg)
            .field("sample_interval", &self.sample_interval)
            .finish_non_exhaustive()
    }
}

impl MemoryStatusMonitor {
    /// Creates a monitor and resolves the pod memory limit.
    pub fn new(
        pool: Arc<dyn MemoryPool>,
        pool_limit_bytes: u64,
        sample_interval: Duration,
        cfg: MemoryMonitorConfig,
    ) -> Arc<Self> {
        let pod_limit_bytes = Self::resolve_pod_limit(&cfg);
        let initial = Arc::new(MemorySnapshot {
            seq: 0,
            sampled_at_unix_ms: 0,
            pool_ratio: None,
            rss_ratio: None,
            memory_state: MemoryPressureState::Normal,
        });
        let (latest_tx, _initial_rx) = watch::channel(Arc::clone(&initial));
        Arc::new(Self {
            pool,
            pool_limit_bytes,
            pod_limit_bytes,
            cfg,
            sample_interval: sample_interval.max(Duration::from_millis(1)),
            state: Mutex::new(MonitorState {
                snapshot: initial,
                entered_cooldown_at: None,
            }),
            latest_tx,
            status_seq: Arc::new(AtomicU64::new(0)),
            stop: Arc::new((Mutex::new(false), Condvar::new())),
        })
    }

    /// Starts the background sampling thread. Call once per monitor.
    pub fn start(self: &Arc<Self>) -> std::io::Result<()> {
        // Publish the real first sample before the RPC server can accept a watch.
        self.sample_once();
        let monitor = Arc::downgrade(self);
        let stop = Arc::clone(&self.stop);
        let interval = self.sample_interval;
        thread::Builder::new()
            .name("lakesoul-memory-monitor".to_string())
            .spawn(move || {
                let (lock, cv) = &*stop;
                loop {
                    let guard = lock.lock().expect("memory monitor stop lock poisoned");
                    if *guard {
                        break;
                    }
                    let (guard, _) = cv
                        .wait_timeout(guard, interval)
                        .expect("memory monitor stop lock poisoned");
                    let stopped = *guard;
                    drop(guard);
                    if stopped {
                        break;
                    }
                    let Some(monitor) = monitor.upgrade() else {
                        break;
                    };
                    monitor.sample_once();
                }
            })
            .map(|_| ())
    }

    /// Stream a first frame, subsequent pressure changes and periodic heartbeats.
    /// Sequence numbers are worker-wide and monotonic across streams and reconnects,
    /// including heartbeat frames.
    pub(crate) fn status_stream(&self, interval: Duration) -> BoxStream<'static, MemorySnapshot> {
        let interval = interval.max(Duration::from_millis(1));
        let initial = (
            self.subscribe(),
            time::Instant::now() + interval,
            None::<MemoryPressureState>,
        );
        let status_seq = Arc::clone(&self.status_seq);
        Box::pin(stream::unfold(
            initial,
            move |(mut rx, mut next_heartbeat, last)| {
                let status_seq = Arc::clone(&status_seq);
                async move {
                    loop {
                        let tick = if last.is_none() {
                            true
                        } else {
                            tokio::select! {
                                changed = rx.changed() => {
                                    changed.ok()?;
                                    false
                                }
                                _ = time::sleep_until(next_heartbeat) => true,
                            }
                        };
                        let snapshot = rx.borrow_and_update().clone();
                        let state = Some(snapshot.memory_state);
                        if !tick && state == last {
                            continue;
                        }
                        next_heartbeat = time::Instant::now() + interval;
                        let seq = status_seq.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
                        let frame = MemorySnapshot { seq, ..*snapshot };
                        return Some((frame, (rx, next_heartbeat, state)));
                    }
                }
            },
        ))
    }

    /// Resolved memory limit used as the RSS denominator, in bytes.
    pub fn pod_limit_bytes(&self) -> Option<u64> {
        self.pod_limit_bytes
    }

    /// Returns the worst-case duration from memory pressure clearing to the
    /// monitor publishing `Normal` again.
    ///
    /// One sample may be needed to leave `Overloaded` and enter `Cooldown`,
    /// and up to one more sample is needed to observe `Cooldown` expiry.
    pub fn recovery_wait_bound(&self) -> Duration {
        self.cfg
            .cooldown
            .saturating_add(self.sample_interval.saturating_mul(2))
    }

    /// Returns the latest memory snapshot.
    pub fn latest(&self) -> Arc<MemorySnapshot> {
        let state = self.state.lock().expect("memory monitor state poisoned");
        Arc::clone(&state.snapshot)
    }

    /// Subscribes to memory snapshot updates.
    pub fn subscribe(&self) -> watch::Receiver<Arc<MemorySnapshot>> {
        self.latest_tx.subscribe()
    }

    /// Checks whether admission is currently allowed by memory pressure.
    ///
    /// Returns true only when the latest snapshot is `Normal`, the live pool
    /// usage ratio is below the threshold (when the pool has a finite limit),
    /// and the latest RSS ratio is below the threshold.
    pub fn check_admission_memory(&self) -> bool {
        let snapshot = self.latest();
        if snapshot.memory_state != MemoryPressureState::Normal {
            return false;
        }
        if self.pool_limit_bytes > 0 {
            let live_pool_ratio = self.pool.reserved() as f64 / self.pool_limit_bytes as f64;
            if live_pool_ratio >= self.cfg.threshold {
                return false;
            }
        }
        if snapshot
            .rss_ratio
            .is_some_and(|ratio| ratio >= self.cfg.threshold)
        {
            return false;
        }
        true
    }

    fn sample_once(&self) {
        let reserved = self.pool.reserved();
        let pool_ratio =
            (self.pool_limit_bytes > 0).then(|| reserved as f64 / self.pool_limit_bytes as f64);
        let rss_ratio = self
            .pod_limit_bytes
            .filter(|limit| *limit > 0)
            .and_then(|limit| read_vm_rss_bytes().map(|rss| rss as f64 / limit as f64));

        let now_instant = Instant::now();
        let sampled_at_unix_ms = now_unix_ms();
        let mut state = self.state.lock().expect("memory monitor state poisoned");
        let overloaded =
            is_high(pool_ratio, self.cfg.threshold) || is_high(rss_ratio, self.cfg.threshold);
        let (next_state, entered_cooldown_at) = match state.snapshot.memory_state {
            MemoryPressureState::Normal => (
                if overloaded {
                    MemoryPressureState::Overloaded
                } else {
                    MemoryPressureState::Normal
                },
                None,
            ),
            MemoryPressureState::Overloaded => {
                if overloaded {
                    (MemoryPressureState::Overloaded, None)
                } else {
                    (MemoryPressureState::Cooldown, Some(now_instant))
                }
            }
            MemoryPressureState::Cooldown => {
                if overloaded {
                    (MemoryPressureState::Overloaded, None)
                } else {
                    let entered = state.entered_cooldown_at.unwrap_or(now_instant);
                    if now_instant.saturating_duration_since(entered) >= self.cfg.cooldown {
                        (MemoryPressureState::Normal, None)
                    } else {
                        (MemoryPressureState::Cooldown, Some(entered))
                    }
                }
            }
        };

        let snapshot = Arc::new(MemorySnapshot {
            seq: state.snapshot.seq + 1,
            sampled_at_unix_ms,
            pool_ratio,
            rss_ratio,
            memory_state: next_state,
        });
        state.snapshot = Arc::clone(&snapshot);
        state.entered_cooldown_at = entered_cooldown_at;
        drop(state);
        self.latest_tx.send_replace(snapshot);
    }

    fn resolve_pod_limit(cfg: &MemoryMonitorConfig) -> Option<u64> {
        if let Some(bytes) = cfg.pod_memory_limit_bytes {
            return (bytes > 0).then_some(bytes);
        }
        read_cgroup_limit_bytes()
    }
}

impl Drop for MemoryStatusMonitor {
    fn drop(&mut self) {
        let (lock, cv) = &*self.stop;
        let mut stopped = lock.lock().expect("memory monitor stop lock poisoned");
        *stopped = true;
        cv.notify_all();
    }
}

fn is_high(ratio: Option<f64>, threshold: f64) -> bool {
    ratio.is_some_and(|ratio| ratio >= threshold)
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

fn read_vm_rss_bytes() -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        let Some(rest) = line.strip_prefix("VmRSS:") else {
            continue;
        };
        let kib = rest.trim().strip_suffix("kB")?.trim().parse::<u64>().ok()?;
        return kib.checked_mul(1024);
    }
    None
}

fn read_cgroup_limit_bytes() -> Option<u64> {
    const UNLIMITED_THRESHOLD: u64 = 1 << 60;
    for path in [
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ] {
        let Ok(raw) = fs::read_to_string(path) else {
            continue;
        };
        let raw = raw.trim();
        if raw == "max" {
            return None;
        }
        let Ok(limit) = raw.parse::<u64>() else {
            return None;
        };
        if limit >= UNLIMITED_THRESHOLD || limit == 0 {
            return None;
        }
        return Some(limit);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer};
    use futures::StreamExt;

    fn monitor(pool: &Arc<dyn MemoryPool>) -> Arc<MemoryStatusMonitor> {
        MemoryStatusMonitor::new(
            Arc::clone(pool),
            100,
            Duration::from_secs(60),
            MemoryMonitorConfig {
                threshold: 0.8,
                cooldown: Duration::ZERO,
                pod_memory_limit_bytes: Some(u64::MAX),
            },
        )
    }

    #[tokio::test]
    async fn first_frame_is_sampled_and_subscription_does_not_own_monitor() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let memory = MemoryConsumer::new("test").register(&pool);
        memory.try_grow(80).unwrap();
        let monitor = monitor(&pool);
        monitor.start().unwrap();
        let mut frames = monitor.status_stream(Duration::from_secs(60));
        let first = frames.next().await.unwrap();
        assert!(first.sampled_at_unix_ms > 0);
        assert_eq!(first.pool_ratio, Some(0.8));
        assert_eq!(first.memory_state, MemoryPressureState::Overloaded);
        let mut reconnected = monitor.status_stream(Duration::from_secs(60));
        let second = reconnected.next().await.unwrap();
        assert_eq!(second.seq, first.seq + 1);
        let weak = Arc::downgrade(&monitor);
        drop(monitor);
        assert!(weak.upgrade().is_none());
        let closed = time::timeout(Duration::from_secs(1), frames.next()).await;
        assert!(closed.unwrap().is_none());
    }

    #[tokio::test]
    async fn live_pool_check_precedes_sampling_and_cooldown_blocks_admission() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let memory = MemoryConsumer::new("test").register(&pool);
        let monitor = monitor(&pool);
        monitor.sample_once();
        let mut frames = monitor.status_stream(Duration::from_secs(60));
        let initial = frames.next().await.unwrap();
        assert_eq!(initial.memory_state, MemoryPressureState::Normal);
        memory.try_grow(80).unwrap();
        assert!(!monitor.check_admission_memory());
        monitor.sample_once();
        let high = frames.next().await.unwrap();
        assert_eq!(high.memory_state, MemoryPressureState::Overloaded);
        memory.shrink(80);
        monitor.sample_once();
        let cooling = frames.next().await.unwrap();
        assert_eq!(cooling.memory_state, MemoryPressureState::Cooldown);
        assert!(!monitor.check_admission_memory());
        monitor.sample_once();
        let recovered = frames.next().await.unwrap();
        assert_eq!(recovered.memory_state, MemoryPressureState::Normal);
        assert!(monitor.check_admission_memory());
    }
}
