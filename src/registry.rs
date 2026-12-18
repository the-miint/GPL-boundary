//! Per-fingerprint worker registry.
//!
//! The registry maps `(tool, canonical_config)` fingerprints to long-lived
//! `Worker`s. The coordinator's batch-handling loop calls
//! `Registry::submit(batch)` for every batch; the registry creates a worker
//! on first sight of a fingerprint and reuses it for every subsequent batch
//! with the same fingerprint.
//!
//! Routing per tool:
//! - `bowtie2-align` → `SubprocessWorker` (sidesteps bowtie2's process-wide
//!   alignment mutex; distinct fingerprints align in parallel because they
//!   live in distinct child processes).
//! - everything else → `InProcessSlot`.
//!
//! ## Eviction
//!
//! Two eviction triggers:
//! 1. **Idle deadline** — any worker whose `last_used + worker_idle_ms <
//!    now` is evicted on the next sweeper tick. Required for bowtie2 since
//!    a loaded index can be hundreds of MB; we cannot let an idle
//!    fingerprint pin that memory indefinitely.
//! 2. **Budget pressure** — when a *new* subprocess fingerprint arrives
//!    and the count of live subprocess workers is already at
//!    `max_workers`, the registry tries to evict the LRU idle subprocess
//!    worker. If none are idle (every existing worker has an in-flight
//!    batch), the new submit is queued into `pending` and dispatched
//!    later when a slot frees up. A batch whose fingerprint has a batch
//!    in `pending` queues behind it (see `pending`).
//!
//! In-process workers are not subject to the budget cap (their resource
//! footprint is small), but they still respect the idle deadline.
//!
//! The sweeper thread ticks every 100ms, and is woken sooner when a slot may
//! have freed (`SweeperWake`): a subprocess worker wakes it as one of its
//! batches ends (after the batch leaves `in_flight`), and a batch queued for
//! a slot wakes it. This keeps queued submits responsive to a freed slot
//! without paying the full tick latency.
//!
//! ## Fingerprint
//!
//! Workers are keyed by `crate::fingerprint::Fingerprint`: the tool and its
//! config in canonical JSON.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::fingerprint::Fingerprint;
use crate::protocol::{BatchRequest, Response};
use crate::workers::{InProcessSlot, ResponseTx, SlotFreed, SubprocessWorker, Worker, WorkerKind};

/// Knobs that control eviction. `Default` gives the daemon's values for the
/// knobs init omits.
///
/// **Note on `max_workers`:** this is a soft limit, not a hard one.
/// Concurrent submitters (the coordinator's batch handler and the
/// sweeper's `try_flush_pending`) each consult `subprocess_count()`
/// before building a new worker, but the build happens outside the
/// workers mutex (intentional — bowtie2's child spawn can take 10s of
/// ms and would otherwise block other dispatches). A second submitter
/// can pass the budget check between the first's check and the first's
/// insert. The transient overrun is bounded by the number of
/// concurrent submitters (today 2), so in practice you may briefly
/// see `max_workers + 1` resident subprocess workers. The next
/// dispatch trims back via the standard eviction path.
#[derive(Debug, Clone, Copy)]
pub struct EvictionConfig {
    /// Maximum number of *subprocess* workers concurrently resident.
    /// In-process workers don't count (cheap to keep around). Soft
    /// limit — see struct-level docs.
    pub max_workers: usize,
    /// Maximum number of *subprocess* workers idle at a time. The sweeper
    /// evicts down to this on every tick when more than this many idle
    /// subprocesses are sitting around. Tracked separately from
    /// `max_workers` so a long burst of work followed by idleness ends
    /// with the right amount of warm capacity.
    pub max_idle_workers: usize,
    /// Per-worker idle deadline. A worker with `last_used + this < now`
    /// AND `in_flight == 0` is evicted.
    pub worker_idle_ms: u64,
    /// Sweeper tick interval: 100 ms, or the env var
    /// `GPL_BOUNDARY_SWEEPER_TICK_MS` (tests set it); mostly a safety net,
    /// since the sweeper is also woken (see the module doc).
    pub sweeper_tick_ms: u64,
}

impl Default for EvictionConfig {
    fn default() -> Self {
        let sweeper_tick_ms = std::env::var("GPL_BOUNDARY_SWEEPER_TICK_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(100);
        Self {
            max_workers: 4,
            max_idle_workers: 4,
            worker_idle_ms: 300_000,
            sweeper_tick_ms,
        }
    }
}

/// Coordinator-owned worker map. Wrapped in `Arc` so the sweeper thread
/// can hold a reference.
pub struct Registry {
    workers: Mutex<HashMap<Fingerprint, Arc<dyn Worker>>>,
    /// Batches waiting for a subprocess slot, with their fingerprints. A
    /// batch stays here until its worker holds it (`hand_over`) or it is
    /// answered (a failed build), and a later
    /// batch of its fingerprint queues behind it (`submit`), so batches of
    /// one fingerprint run in the order they came, even when a slot frees
    /// before the waiting one is dispatched.
    pending: Mutex<VecDeque<(Fingerprint, BatchRequest)>>,
    /// Wakes the sweeper before its tick (see the module doc); shared with
    /// each subprocess worker.
    wake: Arc<SweeperWake>,
    sweeper_shutdown: AtomicBool,
    sweeper_handle: Mutex<Option<JoinHandle<()>>>,
    response_tx: ResponseTx,
    config: EvictionConfig,
}

impl Registry {
    pub fn new(response_tx: ResponseTx, config: EvictionConfig) -> Arc<Self> {
        let r = Self::unstarted(response_tx, config);
        let r_for_thread = Arc::clone(&r);
        let handle = thread::Builder::new()
            .name("gb-sweeper".to_string())
            .spawn(move || sweeper_loop(r_for_thread))
            .expect("failed to spawn registry sweeper thread");
        *r.sweeper_handle.lock().unwrap() = Some(handle);
        r
    }

    /// The registry without its sweeper thread: nothing evicts or
    /// dispatches pending batches but an explicit call.
    fn unstarted(response_tx: ResponseTx, config: EvictionConfig) -> Arc<Self> {
        Arc::new(Self {
            workers: Mutex::new(HashMap::new()),
            pending: Mutex::new(VecDeque::new()),
            wake: Arc::new(SweeperWake::default()),
            sweeper_shutdown: AtomicBool::new(false),
            sweeper_handle: Mutex::new(None),
            response_tx,
            config,
        })
    }

    /// Submit `batch` to the worker for its fingerprint, creating it on first
    /// sight. The batch waits in `pending` instead when a batch of its
    /// fingerprint waits there, or when it needs a new subprocess worker and
    /// every slot is busy.
    pub fn submit(&self, batch: BatchRequest) {
        let fp = Fingerprint::new(&batch.tool, &batch.config);

        // Behind a batch of its fingerprint that waits (see `pending`).
        {
            let mut pending = self.pending.lock().expect("pending mutex");
            if pending.iter().any(|(queued, _)| *queued == fp) {
                pending.push_back((fp, batch));
                return;
            }
        }

        // Fast path: existing worker.
        if let Some(existing) = self.lookup(&fp) {
            existing.submit(batch);
            return;
        }

        // Proactive idle-eviction before checking budget — this gives us
        // the most chances to fit a new fingerprint without queuing.
        self.evict_expired_idle();

        let routes_to_subprocess = batch.tool == "bowtie2-align";
        if routes_to_subprocess && self.subprocess_count() >= self.config.max_workers {
            // Try to evict an idle subprocess worker (LRU among idle).
            if !self.evict_lru_idle_subprocess() {
                // No idle worker available; queue, and wake the sweeper:
                // the busy worker's batch may have ended since the check,
                // its wake spent on a pass that found nothing waiting.
                self.pending
                    .lock()
                    .expect("pending mutex")
                    .push_back((fp, batch));
                self.wake.wake();
                return;
            }
        }

        // Budget OK — build the worker. Construction happens *outside*
        // the workers mutex so a slow init (a streaming context's setup, a
        // bowtie2 child spawn) doesn't block other dispatches.
        let new_worker = match self.build_worker(&batch.tool, &batch.config) {
            Ok(w) => w,
            Err(mut response) => {
                response.batch_id = batch.batch_id;
                let _ = self.response_tx.send(response);
                return;
            }
        };

        // Insert with a peer-check race window: if a concurrent submit
        // built a worker for the same fingerprint while we were
        // constructing, drop ours and use theirs. Today the coordinator
        // is single-threaded so this branch is academic, but it keeps
        // the contract honest for any future concurrent submitter.
        let worker_to_use: Arc<dyn Worker> = {
            let mut map = self.workers.lock().expect("registry workers mutex");
            if let Some(peer) = map.get(&fp).map(Arc::clone) {
                drop(map);
                new_worker.close();
                peer
            } else {
                map.insert(fp, Arc::clone(&new_worker));
                new_worker
            }
        };
        worker_to_use.submit(batch);
    }

    fn lookup(&self, fp: &Fingerprint) -> Option<Arc<dyn Worker>> {
        self.workers
            .lock()
            .expect("registry workers mutex")
            .get(fp)
            .map(Arc::clone)
    }

    // Response is intentionally used as the Err type: setup failures here
    // need to surface as a ready-to-send response on the stdout channel,
    // and boxing on every error path costs an allocation per failure
    // without changing semantics. Suppress the result_large_err lint at
    // each construction site.
    #[allow(clippy::result_large_err)]
    fn build_worker(
        &self,
        tool_name: &str,
        config: &serde_json::Value,
    ) -> Result<Arc<dyn Worker>, Response> {
        if tool_name == "bowtie2-align" {
            let wake = Arc::clone(&self.wake);
            let slot_freed: SlotFreed = Arc::new(move || wake.wake());
            let w = SubprocessWorker::new(tool_name, config, self.response_tx.clone(), slot_freed)?;
            Ok(Arc::new(w))
        } else {
            let w = InProcessSlot::new(tool_name, config, self.response_tx.clone())?;
            Ok(Arc::new(w))
        }
    }

    /// Count workers of `WorkerKind::Subprocess`. Cheap iteration over a
    /// HashMap of typically <= max_workers entries.
    fn subprocess_count(&self) -> usize {
        self.workers
            .lock()
            .expect("registry workers mutex")
            .values()
            .filter(|w| w.kind() == WorkerKind::Subprocess)
            .count()
    }

    /// Evict every worker whose idle deadline has passed AND has no
    /// in-flight batch. Returns the number evicted.
    fn evict_expired_idle(&self) -> usize {
        let deadline = Duration::from_millis(self.config.worker_idle_ms);
        let now = Instant::now();
        let candidates: Vec<Fingerprint> = {
            let map = self.workers.lock().expect("registry workers mutex");
            map.iter()
                .filter(|(_, w)| {
                    w.in_flight() == 0 && now.duration_since(w.last_used()) >= deadline
                })
                .map(|(fp, _)| fp.clone())
                .collect()
        };
        let mut count = 0;
        for fp in candidates {
            if self.evict_one(&fp) {
                count += 1;
            }
        }
        count
    }

    /// Evict the LRU idle subprocess worker. Returns true on success.
    fn evict_lru_idle_subprocess(&self) -> bool {
        let candidate: Option<Fingerprint> = {
            let map = self.workers.lock().expect("registry workers mutex");
            map.iter()
                .filter(|(_, w)| w.kind() == WorkerKind::Subprocess && w.in_flight() == 0)
                .min_by_key(|(_, w)| w.last_used())
                .map(|(fp, _)| fp.clone())
        };
        match candidate {
            Some(fp) => self.evict_one(&fp),
            None => false,
        }
    }

    /// Trim idle subprocess workers down to `max_idle_workers`. Picks the
    /// LRU among idle subprocess workers each iteration.
    fn evict_excess_idle(&self) {
        loop {
            let (idle_count, victim): (usize, Option<Fingerprint>) = {
                let map = self.workers.lock().expect("registry workers mutex");
                let idle: Vec<(&Fingerprint, &Arc<dyn Worker>)> = map
                    .iter()
                    .filter(|(_, w)| w.kind() == WorkerKind::Subprocess && w.in_flight() == 0)
                    .collect();
                let count = idle.len();
                let lru = idle
                    .into_iter()
                    .min_by_key(|(_, w)| w.last_used())
                    .map(|(fp, _)| fp.clone());
                (count, lru)
            };
            if idle_count <= self.config.max_idle_workers {
                return;
            }
            match victim {
                Some(fp) => {
                    if !self.evict_one(&fp) {
                        return;
                    }
                }
                None => return,
            }
        }
    }

    fn evict_one(&self, fp: &Fingerprint) -> bool {
        let removed = {
            let mut map = self.workers.lock().expect("registry workers mutex");
            map.remove(fp)
        };
        if let Some(worker) = removed {
            // Recheck in_flight under the now-released map lock — we
            // dropped the lock between the candidate scan and here, so
            // a concurrent submit could have raced. Skip if a batch
            // arrived in the meantime; reinsert.
            if worker.in_flight() > 0 {
                let mut map = self.workers.lock().expect("registry workers mutex");
                map.insert(fp.clone(), worker);
                return false;
            }
            worker.close();
            true
        } else {
            false
        }
    }

    /// Try to dispatch as many pending batches as possible. Stops when
    /// the head of the queue can't be dispatched. Its one caller is the
    /// sweeper thread (`close_all` joins it before it drains `pending`), so
    /// the front of `pending` stays the batch it read until it takes it off.
    ///
    /// Important: we never call back into `submit()` here, because
    /// `submit()` re-queues on budget pressure — combined with this
    /// loop that would spin forever if `evict_one`'s in-flight re-check
    /// undid an eviction we relied on (`evict_lru_idle_subprocess`
    /// reports "freed a slot" optimistically; a concurrent `submit`
    /// could race the slot back into use). Instead we build and insert
    /// the worker directly. If the build fails (invalid config, child
    /// spawn error, etc.) we surface an error response and move on so
    /// pending stays bounded.
    fn try_flush_pending(self: &Arc<Self>) {
        loop {
            let head = {
                let pending = self.pending.lock().expect("pending mutex");
                pending.front().cloned()
            };
            let (fp, batch) = match head {
                Some(head) => head,
                None => return,
            };

            // Existing worker for this fingerprint? Dispatch immediately.
            if let Some(existing) = self.lookup(&fp) {
                self.hand_over(existing.as_ref(), batch);
                continue;
            }

            // Need to build. Check budget.
            let routes_to_subprocess = batch.tool == "bowtie2-align";
            if routes_to_subprocess
                && self.subprocess_count() >= self.config.max_workers
                && !self.evict_lru_idle_subprocess()
            {
                return; // can't dispatch right now
            }

            // Build the worker and dispatch directly — bypassing submit()
            // so we never re-queue and risk an infinite loop with the
            // sweeper undoing eviction decisions mid-flush. The batch stays
            // at the front of `pending` meanwhile (see `pending`).
            let worker_arc: Arc<dyn Worker> = match self.build_worker(&batch.tool, &batch.config) {
                Ok(w) => w,
                Err(mut response) => {
                    response.batch_id = batch.batch_id;
                    let _ = self.response_tx.send(response);
                    self.pending.lock().expect("pending mutex").pop_front();
                    continue;
                }
            };

            // Peer-check race: a concurrent `submit` may have inserted
            // the same fingerprint between our lookup and now. Honor
            // the peer and discard our duplicate.
            let dispatch_target: Arc<dyn Worker> = {
                let mut map = self.workers.lock().expect("registry workers mutex");
                if let Some(peer) = map.get(&fp).map(Arc::clone) {
                    drop(map);
                    worker_arc.close();
                    peer
                } else {
                    map.insert(fp, Arc::clone(&worker_arc));
                    worker_arc
                }
            };
            self.hand_over(dispatch_target.as_ref(), batch);
        }
    }

    /// Submit the front of `pending` (`batch`) to `worker`, then take it off
    /// (see `pending`). No lock is held while the worker takes it: a
    /// subprocess's stdin write can block, and `Registry::submit` takes
    /// `pending`'s lock.
    fn hand_over(&self, worker: &dyn Worker, batch: BatchRequest) {
        worker.submit(batch);
        self.pending.lock().expect("pending mutex").pop_front();
    }

    /// Close every worker and stop the sweeper. Blocking — drains queued
    /// batches, runs C `destroy` hooks (or reaps subprocesses), joins
    /// worker threads. After this returns, no further responses will be
    /// sent on the `ResponseTx`. Pending batches that never got
    /// dispatched receive an error response so the coordinator's
    /// response counters stay consistent.
    pub fn close_all(&self) {
        // Stop the sweeper first to avoid races where it's evicting
        // while we're draining.
        self.sweeper_shutdown.store(true, Ordering::Release);
        self.wake.wake();
        if let Ok(mut handle_guard) = self.sweeper_handle.lock() {
            if let Some(h) = handle_guard.take() {
                let _ = h.join();
            }
        }

        // Fail any pending batches that never dispatched. The
        // coordinator counts each Response so leaving these silent
        // would make the drain loop wait forever for "missing"
        // responses.
        let pending: Vec<BatchRequest> = {
            let mut pending = self.pending.lock().expect("pending mutex");
            pending.drain(..).map(|(_, batch)| batch).collect()
        };
        for batch in pending {
            let mut r = Response::error(format!(
                "Pending batch for tool '{}' was not dispatched before shutdown",
                batch.tool
            ));
            r.batch_id = batch.batch_id;
            let _ = self.response_tx.send(r);
        }

        let workers = std::mem::take(&mut *self.workers.lock().expect("registry workers mutex"));
        for (_, w) in workers {
            w.close();
        }
    }

    /// Sum of in_flight counters across all live workers. Used by the
    /// coordinator's session-end drain loop to know when every batch
    /// has emitted a response.
    pub fn in_flight_total(&self) -> u32 {
        self.workers
            .lock()
            .expect("registry workers mutex")
            .values()
            .map(|w| w.in_flight())
            .sum()
    }

    /// Number of batches queued but not yet dispatched. Used by the
    /// coordinator's session-end drain loop together with
    /// `in_flight_total` — both must reach zero before close_all runs,
    /// otherwise queued batches would be cancelled with errors.
    pub fn pending_count(&self) -> usize {
        self.pending.lock().expect("pending mutex").len()
    }

    /// Test-only: how many fingerprints have a live worker.
    #[cfg(test)]
    pub fn worker_count(&self) -> usize {
        self.workers.lock().unwrap().len()
    }

    /// Test-only: how many subprocess workers are currently resident.
    #[cfg(test)]
    #[allow(dead_code)]
    pub fn subprocess_count_for_test(&self) -> usize {
        self.subprocess_count()
    }
}

/// Background sweeper. Wakes every `sweeper_tick_ms`, or sooner when woken
/// (see the module doc; `close_all` wakes it to stop), to evict expired idle
/// workers and flush pending submits.
fn sweeper_loop(registry: Arc<Registry>) {
    let tick = Duration::from_millis(registry.config.sweeper_tick_ms);
    while !registry.sweeper_shutdown.load(Ordering::Acquire) {
        registry.evict_expired_idle();
        registry.evict_excess_idle();
        registry.try_flush_pending();

        registry.wake.wait(tick);
    }
}

/// The sweeper's wake-up: `woken` keeps a wake that comes while the sweeper
/// is not waiting (mid-pass) for its next wait, so none is lost.
#[derive(Default)]
struct SweeperWake {
    woken: Mutex<bool>,
    cv: Condvar,
}

impl SweeperWake {
    fn wake(&self) {
        *self.woken.lock().expect("sweeper wake mutex") = true;
        self.cv.notify_all();
    }

    /// Wait up to `tick`, unless woken since the last wait.
    fn wait(&self, tick: Duration) {
        let mut woken = self.woken.lock().expect("sweeper wake mutex");
        if !*woken {
            woken = self
                .cv
                .wait_timeout(woken, tick)
                .expect("sweeper wake mutex")
                .0;
        }
        *woken = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    /// A batch of `tool` with `config`, numbered `id`, whose input segment
    /// does not exist.
    fn request(tool: &str, config: serde_json::Value, id: u64) -> BatchRequest {
        BatchRequest {
            tool: tool.to_string(),
            config,
            shm_input: format!("/gb-does-not-exist-{id}"),
            shm_input_size: 0,
            batch_id: Some(id),
            metrics: false,
            received_at: None,
        }
    }

    /// Put `batch` in `pending` with its fingerprint, as `submit` queues it.
    fn queue(reg: &Registry, batch: BatchRequest) {
        let fp = Fingerprint::new(&batch.tool, &batch.config);
        reg.pending.lock().unwrap().push_back((fp, batch));
    }

    fn make_response_channel() -> (ResponseTx, mpsc::Receiver<Response>) {
        mpsc::channel()
    }

    fn fast_eviction_config(idle_ms: u64) -> EvictionConfig {
        EvictionConfig {
            max_workers: 4,
            max_idle_workers: 4,
            worker_idle_ms: idle_ms,
            sweeper_tick_ms: 25,
        }
    }

    #[test]
    fn test_a_batch_runs_after_a_pending_batch_of_its_fingerprint() {
        // A batch whose fingerprint has a batch waiting in `pending` (queued
        // while every subprocess slot was busy) runs after it, even when a
        // slot is free by the time it arrives. The state is set up directly
        // (the queued batch, no worker for its fingerprint) on a registry
        // without a sweeper, so pending batches are dispatched only when the
        // test flushes them. Only bowtie2-align batches are queued in a
        // session; a fasttree batch stands in, run in process, so the test
        // needs no child or index.
        let (tx, rx) = make_response_channel();
        let reg = Registry::unstarted(tx, fast_eviction_config(60_000));
        let batch = |id| {
            request(
                "fasttree",
                serde_json::json!({"seq_type": "nucleotide"}),
                id,
            )
        };
        queue(&reg, batch(1));
        reg.submit(batch(2));
        reg.try_flush_pending();
        let order: Vec<Option<u64>> = (0..2)
            .map(|_| rx.recv_timeout(Duration::from_secs(5)).unwrap().batch_id)
            .collect();
        assert_eq!(order, [Some(1), Some(2)]);
        reg.close_all();
    }

    #[test]
    fn test_a_wake_before_the_sweeper_waits_is_kept() {
        // A wake that comes while the sweeper is mid-pass (not waiting) ends
        // its next wait at once, and is used up by it.
        let wake = SweeperWake::default();
        wake.wake();
        let start = Instant::now();
        wake.wait(Duration::from_secs(60));
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "{:?}",
            start.elapsed()
        );
        assert!(!*wake.woken.lock().unwrap(), "the wait used the wake up");
    }

    /// A worker whose first `submit` takes its batch only once the test
    /// releases it, as `SubprocessWorker::submit` runs its closed, dead and
    /// serialization checks before the batch takes its place in the worker's
    /// order (under its stdin lock); it records the batches in the order it
    /// took them.
    struct HeldWorker {
        entered: mpsc::Sender<u64>,
        release: Mutex<mpsc::Receiver<()>>,
        hold: AtomicBool,
        taken: Mutex<Vec<u64>>,
    }

    impl Worker for HeldWorker {
        fn submit(&self, batch: BatchRequest) {
            let id = batch.batch_id.unwrap();
            if self.hold.swap(false, Ordering::AcqRel) {
                self.entered.send(id).unwrap();
                let release = self.release.lock().unwrap();
                release.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            self.taken.lock().unwrap().push(id);
        }
        fn last_used(&self) -> Instant {
            Instant::now()
        }
        fn close(&self) {}
        fn in_flight(&self) -> u32 {
            0
        }
        fn kind(&self) -> WorkerKind {
            WorkerKind::Subprocess
        }
    }

    #[test]
    fn test_a_batch_being_handed_over_keeps_a_later_one_behind_it() {
        // While the sweeper hands a pending batch to its worker (the worker
        // still taking it), a later batch of its fingerprint queues behind
        // it rather than reaching the worker first.
        let (tx, _rx) = make_response_channel();
        let reg = Registry::unstarted(tx, fast_eviction_config(60_000));
        let batch = |id| {
            request(
                "bowtie2-align",
                serde_json::json!({"index_path": "/gb-no-index"}),
                id,
            )
        };
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let worker = Arc::new(HeldWorker {
            entered: entered_tx,
            release: Mutex::new(release_rx),
            hold: AtomicBool::new(true),
            taken: Mutex::new(Vec::new()),
        });
        let first = batch(1);
        let held: Arc<dyn Worker> = worker.clone();
        let fp = Fingerprint::new(&first.tool, &first.config);
        reg.workers.lock().unwrap().insert(fp, held);
        queue(&reg, first);
        let flushing = {
            let reg = Arc::clone(&reg);
            thread::spawn(move || reg.try_flush_pending())
        };
        assert_eq!(entered_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
        reg.submit(batch(2));
        release_tx.send(()).unwrap();
        flushing.join().unwrap();
        assert_eq!(*worker.taken.lock().unwrap(), [1, 2]);
        assert_eq!(reg.pending_count(), 0);
        reg.close_all();
    }

    #[test]
    fn test_a_batch_queued_for_a_slot_wakes_the_sweeper() {
        // A bowtie2-align batch with no slot to take (`max_workers` 0, so no
        // child starts) is queued and wakes the sweeper: the busy batch it
        // waits for may have ended as it queued, that batch's wake spent.
        let (tx, _rx) = make_response_channel();
        let config = EvictionConfig {
            max_workers: 0,
            ..fast_eviction_config(60_000)
        };
        let reg = Registry::unstarted(tx, config);
        reg.submit(request(
            "bowtie2-align",
            serde_json::json!({"index_path": "/gb-no-index"}),
            1,
        ));
        assert_eq!(reg.pending_count(), 1);
        assert!(*reg.wake.woken.lock().unwrap(), "the sweeper was woken");
        reg.close_all();
    }

    #[test]
    fn test_registry_caches_worker_per_fingerprint() {
        let (tx, rx) = make_response_channel();
        let reg = Registry::new(tx, fast_eviction_config(60_000));
        let b = |id: u64, shm: &str| BatchRequest {
            tool: "fasttree".to_string(),
            config: serde_json::json!({"seq_type": "nucleotide"}),
            shm_input: shm.to_string(),
            shm_input_size: 0,
            batch_id: Some(id),
            metrics: false,
            received_at: None,
        };
        reg.submit(b(1, "/gb-does-not-exist-1"));
        reg.submit(b(2, "/gb-does-not-exist-2"));
        for _ in 0..2 {
            let _ = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        }
        assert_eq!(reg.worker_count(), 1);
        reg.close_all();
    }

    #[test]
    fn test_registry_distinct_fingerprints_get_distinct_workers() {
        let (tx, rx) = make_response_channel();
        let reg = Registry::new(tx, fast_eviction_config(60_000));
        reg.submit(BatchRequest {
            tool: "fasttree".to_string(),
            config: serde_json::json!({"seq_type": "nucleotide"}),
            shm_input: "/gb-does-not-exist-1".to_string(),
            shm_input_size: 0,
            batch_id: Some(1),
            metrics: false,
            received_at: None,
        });
        reg.submit(BatchRequest {
            tool: "fasttree".to_string(),
            config: serde_json::json!({"seq_type": "protein"}),
            shm_input: "/gb-does-not-exist-2".to_string(),
            shm_input_size: 0,
            batch_id: Some(2),
            metrics: false,
            received_at: None,
        });
        for _ in 0..2 {
            let _ = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        }
        assert_eq!(reg.worker_count(), 2);
        reg.close_all();
    }

    #[test]
    fn test_registry_unknown_tool_does_not_create_worker() {
        let (tx, rx) = make_response_channel();
        let reg = Registry::new(tx, fast_eviction_config(60_000));
        reg.submit(BatchRequest {
            tool: "not-a-real-tool".to_string(),
            config: serde_json::json!({}),
            shm_input: "/x".to_string(),
            shm_input_size: 0,
            batch_id: Some(1),
            metrics: false,
            received_at: None,
        });
        let response = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(!response.success);
        assert_eq!(response.batch_id, Some(1));
        assert_eq!(reg.worker_count(), 0);
        reg.close_all();
    }

    #[test]
    fn test_registry_idle_eviction_in_process() {
        // Idle deadline 50ms, sweeper tick 25ms. Run a batch, wait
        // 200ms, verify the worker was evicted.
        let (tx, rx) = make_response_channel();
        let reg = Registry::new(tx, fast_eviction_config(50));
        reg.submit(BatchRequest {
            tool: "fasttree".to_string(),
            config: serde_json::json!({"seq_type": "nucleotide"}),
            shm_input: "/gb-idle-evict-test".to_string(),
            shm_input_size: 0,
            batch_id: Some(1),
            metrics: false,
            received_at: None,
        });
        let _ = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(reg.worker_count(), 1);
        thread::sleep(Duration::from_millis(200));
        assert_eq!(
            reg.worker_count(),
            0,
            "Worker should have been evicted after the idle deadline"
        );
        reg.close_all();
    }
}
