//! Worker abstraction for the per-fingerprint dispatcher.
//!
//! A `Worker` owns the long-lived state for one `(tool, config)` fingerprint
//! and serves batches submitted to that fingerprint. There are two
//! implementations:
//!
//! - `InProcessSlot` — runs the tool's `tools::Runner`: its streaming
//!   context (for tools that have one) or the tool per batch (for tools
//!   that don't), through the native front end (`frontend::respond`).
//!   Used by every tool the registry does not route to a subprocess.
//!   Each slot owns a dedicated worker thread that drains a per-slot mpsc
//!   queue, so same-fingerprint batches are naturally serialized while
//!   distinct fingerprints run in parallel.
//!
//! - `SubprocessWorker` — drives a child gpl-boundary process via stdin/stdout
//!   pipes. Used by bowtie2-align so two distinct indexes can align in
//!   parallel without colliding on bowtie2's process-wide global mutex.
//!   Spawned with `gpl-boundary --worker bowtie2-align` plus the config
//!   JSON on the first stdin line.
//!
//! ## Async dispatch
//!
//! `submit` is fire-and-forget: it enqueues the batch on the worker's
//! internal channel and returns immediately. The worker produces a
//! `Response` later and sends it on the shared `Sender<Response>` passed
//! at construction. The coordinator merges those responses with stdin
//! events in its main loop, which is what unlocks cross-fingerprint
//! parallelism.

use std::io::{BufRead, BufReader, Read, Write};
use std::panic::{self, AssertUnwindSafe};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use crate::frontend;
use crate::protocol::{BatchRequest, Response};
use crate::shm;
use crate::tools::{self, Runner};

/// Channel the coordinator listens on for completed batch responses. Every
/// `Worker` impl is constructed with a clone of this sender. The coordinator
/// bridges it into its merged `Event` stream via a small forwarder thread —
/// `workers` itself doesn't need to know about the coordinator's `Event`
/// type, which keeps the dispatch glue out of this module.
pub type ResponseTx = Sender<Response>;

/// Wall-clock instant captured as epoch-millis. The eviction sweeper
/// reads `last_used` on every tick across many workers; an `AtomicU64` is
/// cheaper than a `Mutex<Instant>` and avoids contention with active
/// `submit` callers.
fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Distinguishes workers that count against the subprocess budget
/// (`max_workers`) from in-process workers that do not. The registry
/// uses this to decide whether to apply eviction pressure when a new
/// fingerprint arrives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerKind {
    InProcess,
    Subprocess,
}

/// One worker handles all batches for a single `(tool, config)` fingerprint.
/// Implementations must be `Send + Sync` because the registry hands out
/// `Arc<dyn Worker>` and submits run on the coordinator thread.
///
/// `submit` is fire-and-forget — the response arrives later on the
/// `ResponseTx` the worker was constructed with. Callers do not block.
pub trait Worker: Send + Sync {
    /// Enqueue `batch` for asynchronous execution. Implementations must
    /// always emit exactly one `Response` on the registry's `ResponseTx`,
    /// even on internal failures; the coordinator counts responses to
    /// know when everything is drained at session end.
    fn submit(&self, batch: BatchRequest);

    /// Wall-clock instant of the most recent submit. Used by the LRU +
    /// idle-deadline sweeper. Reads must be cheap enough to call from
    /// the eviction tick.
    fn last_used(&self) -> Instant;

    /// Graceful close. Idempotent, blocking. Drains any queued batches,
    /// runs the C `destroy` hook (or reaps the subprocess), joins the
    /// internal thread(s). After `close()` returns, no further responses
    /// will arrive on the `ResponseTx`.
    fn close(&self);

    /// Number of batches submitted but not yet responded to. The
    /// eviction sweeper consults this to enforce the "in-flight workers
    /// are protected from eviction" invariant. Implementations must
    /// increment *before* dispatching the batch and decrement *after*
    /// pushing the response onto `ResponseTx`, never the other way
    /// around — otherwise the registry could evict mid-response.
    fn in_flight(&self) -> u32;

    /// Whether this worker counts against the subprocess `max_workers`
    /// budget. In-process slots return `InProcess` (cheap, no budget
    /// pressure); subprocess workers return `Subprocess`.
    fn kind(&self) -> WorkerKind;
}

// ---------------------------------------------------------------------------
// InProcessSlot
// ---------------------------------------------------------------------------

/// In-process worker.
///
/// Three states matter for `submit`:
/// - **Streaming, open** — the runner is the tool's streaming context,
///   `closed == false`. The worker thread runs each batch on it.
/// - **Non-streaming** — the tool's `create_streaming_context` returned
///   `Ok(None)`, so the runner is the tool itself, `closed == false`. Each
///   batch runs the tool afresh.
/// - **Closed** — `closed == true`. New submits respond with an error
///   without entering the worker thread; the worker thread itself has
///   already exited.
pub struct InProcessSlot {
    /// Sender into the worker thread's input queue. Wrapped in
    /// `Mutex<Option<...>>` so `close()` can drop it (signaling EOF to the
    /// worker thread) idempotently without consuming `self`.
    tx: Mutex<Option<Sender<BatchRequest>>>,
    /// Worker thread handle, taken by `close()` to join.
    thread: Mutex<Option<JoinHandle<()>>>,
    response_tx: ResponseTx,
    /// Whether the runner is a streaming context; static for the slot's
    /// lifetime. Read by tests, to check routing without inferring it from
    /// a failure response.
    #[cfg_attr(not(test), allow(dead_code))]
    streaming_supported: bool,
    closed: AtomicBool,
    last_used_ms: AtomicU64,
    /// Submitted batches not yet responded to. Incremented before push
    /// to the worker thread's input queue; decremented by the worker
    /// thread *after* it pushes the response onto `response_tx`. Read
    /// by the registry's eviction sweeper.
    in_flight: Arc<AtomicU32>,
    tool_name: String,
}

impl InProcessSlot {
    /// Build a slot for `tool_name` with `config`.
    ///
    /// On success the slot has spawned its worker thread and is ready to
    /// accept `submit` calls. On failure (unknown tool, `create_streaming_context`
    /// errored), no thread or context is leaked — the caller surfaces the
    /// returned `Response` to the client and discards the slot.
    #[allow(clippy::result_large_err)] // see registry::build_worker
    pub fn new(
        tool_name: &str,
        config: &serde_json::Value,
        response_tx: ResponseTx,
    ) -> Result<Self, Response> {
        let (runner, schema_version) = tools::open(tool_name, config)?;
        let streaming_supported = matches!(runner, Runner::Streaming(_));

        let (tx, rx) = mpsc::channel::<BatchRequest>();
        let in_flight = Arc::new(AtomicU32::new(0));
        let worker_response_tx = response_tx.clone();
        let tool_name_for_thread = tool_name.to_string();
        let in_flight_for_thread = Arc::clone(&in_flight);
        let thread = thread::Builder::new()
            .name(format!("gb-inproc-{tool_name}"))
            .spawn(move || {
                worker_thread_main(
                    rx,
                    Some(runner),
                    schema_version,
                    tool_name_for_thread,
                    worker_response_tx,
                    in_flight_for_thread,
                );
            })
            .expect("failed to spawn InProcessSlot worker thread");

        Ok(Self {
            tx: Mutex::new(Some(tx)),
            thread: Mutex::new(Some(thread)),
            response_tx,
            streaming_supported,
            closed: AtomicBool::new(false),
            last_used_ms: AtomicU64::new(now_epoch_ms()),
            in_flight,
            tool_name: tool_name.to_string(),
        })
    }
}

/// Worker-thread loop body. Owns the runner and exits when the input
/// channel is closed. Drops the runner on exit so a streaming context's C
/// `destroy` hook runs before the thread terminates.
///
/// The `in_flight` decrement happens *after* `response_tx.send` so the
/// registry's eviction sweeper, which checks `in_flight() == 0`, never
/// observes idle while a response is still in transit.
///
/// A panic while a batch is handled (decoding it, the tool call, writing
/// its outputs) answers the batch with an error rather than ending the
/// thread, which would leave that batch and the queued ones unanswered and
/// `in_flight` raised. A streaming context, which the panic may have left
/// mid-update, is dropped, so later batches fail fast; a per-batch runner
/// holds no state and runs on.
fn worker_thread_main(
    rx: mpsc::Receiver<BatchRequest>,
    mut runner: Option<Runner>,
    schema_version: u32,
    tool_name: String,
    response_tx: ResponseTx,
    in_flight: Arc<AtomicU32>,
) {
    while let Ok(batch) = rx.recv() {
        let run = panic::catch_unwind(AssertUnwindSafe(|| match runner.as_mut() {
            Some(runner) => frontend::respond(&batch, schema_version, |input| {
                runner.run(&batch.config, input)
            }),
            None => Response::error(format!(
                "Worker for tool '{tool_name}' has no streaming context: \
                 an earlier batch panicked"
            )),
        }));
        let mut response = run.unwrap_or_else(|payload| {
            if matches!(runner, Some(Runner::Streaming(_))) {
                runner = None;
            }
            Response::error(format!(
                "Tool '{tool_name}' panicked handling this batch: {}",
                panic_message(payload.as_ref())
            ))
        });
        response.batch_id = batch.batch_id;
        // If the coordinator is gone (channel closed) there's nothing useful
        // we can do with the response — drop it and exit. The cleanup
        // registry + miint's PID-staleness sweep handle any orphan shm.
        let send_result = response_tx.send(response);
        in_flight.fetch_sub(1, Ordering::AcqRel);
        if send_result.is_err() {
            break;
        }
    }
    // Drop the runner here so a streaming context's C `destroy` runs on
    // this worker thread, not on whoever happens to drop the slot.
    drop(runner);
}

/// A panic's message, when it has one.
fn panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("(no message)")
}

impl Worker for InProcessSlot {
    fn submit(&self, batch: BatchRequest) {
        if self.closed.load(Ordering::Acquire) {
            let mut r = Response::error(format!(
                "Worker for tool '{}' has been closed; submit a new batch \
                 to spawn a fresh worker",
                self.tool_name
            ));
            r.batch_id = batch.batch_id;
            let _ = self.response_tx.send(r);
            return;
        }

        // Snapshot the sender under the mutex; we don't hold the lock across
        // the send to avoid blocking close() on a slow consumer (the
        // worker thread). mpsc is unbounded so send never blocks anyway,
        // but the discipline matters for future bounded variants.
        let tx_opt = self
            .tx
            .lock()
            .expect("InProcessSlot tx mutex poisoned")
            .as_ref()
            .cloned();
        match tx_opt {
            Some(tx) => {
                self.last_used_ms.store(now_epoch_ms(), Ordering::Relaxed);
                // Increment in_flight *before* push so the eviction
                // sweeper never sees a window where the batch is queued
                // but in_flight is 0.
                self.in_flight.fetch_add(1, Ordering::AcqRel);
                let batch_id = batch.batch_id;
                if tx.send(batch).is_err() {
                    // Worker thread exited unexpectedly. Decrement to
                    // restore in_flight invariant, then surface error.
                    self.in_flight.fetch_sub(1, Ordering::AcqRel);
                    let mut r = Response::error(format!(
                        "Worker thread for tool '{}' is gone",
                        self.tool_name
                    ));
                    r.batch_id = batch_id;
                    let _ = self.response_tx.send(r);
                }
            }
            None => {
                // close() already ran. Honor the closed-slot contract.
                let mut r = Response::error(format!(
                    "Worker for tool '{}' has been closed",
                    self.tool_name
                ));
                r.batch_id = batch.batch_id;
                let _ = self.response_tx.send(r);
            }
        }
    }

    fn last_used(&self) -> Instant {
        // Anchor on `Instant::now()` minus elapsed wall-time. SystemTime
        // can step backward via NTP; saturating_sub clamps that case.
        let now_ms = now_epoch_ms();
        let last_ms = self.last_used_ms.load(Ordering::Relaxed);
        let elapsed_ms = now_ms.saturating_sub(last_ms);
        Instant::now() - std::time::Duration::from_millis(elapsed_ms)
    }

    fn close(&self) {
        // Mark closed first so any racing submit() bails out without queueing.
        self.closed.store(true, Ordering::Release);
        // Drop the input sender → worker thread sees recv() error after
        // draining queued batches → exits → drops streaming context (C destroy).
        if let Ok(mut guard) = self.tx.lock() {
            *guard = None;
        }
        if let Ok(mut handle) = self.thread.lock() {
            if let Some(h) = handle.take() {
                let _ = h.join();
            }
        }
    }

    fn in_flight(&self) -> u32 {
        self.in_flight.load(Ordering::Acquire)
    }

    fn kind(&self) -> WorkerKind {
        WorkerKind::InProcess
    }
}

// ---------------------------------------------------------------------------
// SubprocessWorker
// ---------------------------------------------------------------------------

/// Per-in-flight-batch bookkeeping the reader thread needs: it matches a
/// response to its sender (submission order, via `batch_id` on a crash drain)
/// and, when the batch opted into metrics, computes the daemon-clock fields
/// from the two timestamps. Pushed by `submit` at stdin-write time.
struct InFlight {
    /// This worker's submit number for the batch: identifies the entry
    /// when a failed send withdraws it (`withdraw`).
    seq: u64,
    batch_id: Option<u64>,
    /// Coordinator-receive time (from `BatchRequest.received_at`). `None` if
    /// the batch was never stamped. `dispatched_at - received_at` is the
    /// queue/dispatch latency reported as `t_dispatch_ms`.
    received_at: Option<Instant>,
    /// When `submit` wrote this batch to the child's stdin. `now -
    /// dispatched_at` at response time is the daemon-observed worker portion
    /// reported as `t_worker_ms`.
    dispatched_at: Instant,
    /// Whether the caller opted into metrics — gates the clock work + the
    /// injection into the response.
    metrics: bool,
}

/// Subprocess worker. Spawns `gpl-boundary --worker <tool>` and feeds it
/// batches over a pipe. The child runs the tool's streaming context against
/// its own copy of the shared-memory input, writes Arrow IPC output to a
/// fresh shm, and emits a `Response` line on stdout — the parent's reader
/// thread forwards each one onto the global `ResponseTx`.
///
/// Why subprocess: bowtie2 holds process-wide global state behind a mutex,
/// so two batches running in one process always serialize. Splitting one
/// process per fingerprint sidesteps that mutex while preserving the
/// loaded-index reuse benefit (each child loads its index exactly once).
///
/// Output shm names use the *child's* PID (`/gb-{child_pid}-...`), so
/// miint's PID-staleness sweep correctly attributes orphans on a child
/// crash.
pub struct SubprocessWorker {
    /// Pipe to the child's stdin. Wrapped so `close()` can drop it
    /// (sending EOF) idempotently. Locked across each write, so two
    /// submits from different threads cannot interleave their lines.
    stdin: Mutex<Option<ChildStdin>>,
    /// Reader thread join handle.
    reader: Mutex<Option<JoinHandle<()>>>,
    /// Child handle.
    child: Mutex<Option<Child>>,
    /// PID of the child. Captured here for diagnostics (the post-crash
    /// orphan-shm sweep gets its own copy via the reader thread).
    #[allow(dead_code)]
    child_pid: u32,
    response_tx: ResponseTx,
    last_used_ms: AtomicU64,
    /// Set by `close()` to indicate parent-initiated graceful shutdown.
    /// Shared with the reader thread so it can distinguish "EOF because
    /// I closed stdin" from "EOF because the child crashed".
    closed: Arc<AtomicBool>,
    /// Set when the reader thread observes EOF on the child's stdout
    /// (child crashed or exited unexpectedly). Once true, future
    /// `submit` calls emit error responses without trying to write to
    /// the dead pipe. There is no auto-respawn: restarting gpl-boundary
    /// recovers the fingerprint.
    fingerprint_dead: Arc<AtomicBool>,
    /// In-submission-order records of batches written to the child's stdin
    /// but not yet responded to. Pushed by `submit`, popped by the reader
    /// thread on each response (which also uses the timestamps to compute the
    /// daemon-clock metrics fields). On a crash the reader drains the queue
    /// and emits error responses for every still-pending `batch_id` so the
    /// coordinator's drain loop can complete.
    in_flight_ids: Arc<Mutex<std::collections::VecDeque<InFlight>>>,
    /// Submitted batches not yet responded to. Incremented in `submit`
    /// before the stdin write; decremented by the reader thread *after*
    /// pushing the response onto `response_tx`. Read by the registry's
    /// eviction sweeper to enforce in-flight protection.
    in_flight: Arc<AtomicU32>,
    /// The next submit's `InFlight::seq`.
    next_seq: AtomicU64,
    tool_name: String,
}

impl SubprocessWorker {
    /// Spawn a child gpl-boundary worker process for `tool_name` with
    /// `config`. The child reads `config` as the first line on its stdin,
    /// initializes its streaming context, then loops reading
    /// `BatchRequest` lines until EOF.
    ///
    /// Returns `Err(response)` if the spawn or the config write fails. The
    /// child sends no acknowledgement: an error making its context reaches
    /// the caller through the normal response path.
    #[allow(clippy::result_large_err)] // see registry::build_worker
    pub fn new(
        tool_name: &str,
        config: &serde_json::Value,
        response_tx: ResponseTx,
    ) -> Result<Self, Response> {
        let exe = std::env::current_exe().map_err(|e| {
            Response::error(format!("Failed to locate gpl-boundary executable: {e}"))
        })?;

        let mut child = Command::new(&exe)
            .arg("--worker")
            .arg(tool_name)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(|e| Response::error(format!("Failed to spawn worker '{tool_name}': {e}")))?;

        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| Response::error("Failed to capture worker stdin pipe".to_string()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| Response::error("Failed to capture worker stdout pipe".to_string()))?;

        // Send config on the first line so the child can build its context
        // before any batch arrives.
        let config_line = format!(
            "{}\n",
            serde_json::to_string(config).unwrap_or_else(|_| "{}".to_string())
        );
        stdin
            .write_all(config_line.as_bytes())
            .map_err(|e| Response::error(format!("Failed to send config to worker: {e}")))?;
        stdin
            .flush()
            .map_err(|e| Response::error(format!("Failed to flush config: {e}")))?;

        let child_pid = child.id();
        let tool_name_owned = tool_name.to_string();
        let reader_response_tx = response_tx.clone();
        let in_flight = Arc::new(AtomicU32::new(0));
        let in_flight_for_thread = Arc::clone(&in_flight);
        let in_flight_ids: Arc<Mutex<std::collections::VecDeque<InFlight>>> =
            Arc::new(Mutex::new(std::collections::VecDeque::new()));
        let in_flight_ids_for_thread = Arc::clone(&in_flight_ids);
        let fingerprint_dead = Arc::new(AtomicBool::new(false));
        let fingerprint_dead_for_thread = Arc::clone(&fingerprint_dead);
        let closed = Arc::new(AtomicBool::new(false));
        let closed_for_thread = Arc::clone(&closed);
        let reader = thread::Builder::new()
            .name(format!("gb-sub-rd-{tool_name}"))
            .spawn(move || {
                subprocess_reader_main(
                    stdout,
                    reader_response_tx,
                    tool_name_owned,
                    in_flight_for_thread,
                    in_flight_ids_for_thread,
                    fingerprint_dead_for_thread,
                    closed_for_thread,
                    child_pid,
                );
            })
            .expect("failed to spawn SubprocessWorker reader thread");

        Ok(Self {
            stdin: Mutex::new(Some(stdin)),
            reader: Mutex::new(Some(reader)),
            child: Mutex::new(Some(child)),
            child_pid,
            response_tx,
            last_used_ms: AtomicU64::new(now_epoch_ms()),
            closed,
            fingerprint_dead,
            in_flight_ids,
            in_flight,
            next_seq: AtomicU64::new(0),
            tool_name: tool_name.to_string(),
        })
    }
}

/// Reader thread for a `SubprocessWorker`: parses NDJSON `Response` lines
/// from the child's stdout and forwards them to the registry's
/// `ResponseTx`. Exits on EOF. `stdout` is any reader, so tests can feed
/// it the child's lines.
///
/// On normal shutdown (parent dropped the child's stdin) the loop sees
/// EOF after the child finished its last batch, so `in_flight_ids` is
/// empty and we just exit. On a crash the child dies mid-batch — the
/// loop sees EOF with `in_flight_ids` non-empty. We drain that queue,
/// emit an error response for every batch_id that will never get a
/// real response, and best-effort sweep the segments no response named so
/// miint's PID-staleness sweep has less to do.
///
/// `in_flight` is decremented *after* pushing the response, mirroring
/// `worker_thread_main` — the registry's eviction sweeper must never
/// observe `in_flight == 0` while a response is still in transit.
#[allow(clippy::too_many_arguments)]
fn subprocess_reader_main(
    stdout: impl Read,
    response_tx: ResponseTx,
    tool_name: String,
    in_flight: Arc<AtomicU32>,
    in_flight_ids: Arc<Mutex<std::collections::VecDeque<InFlight>>>,
    fingerprint_dead: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
    child_pid: u32,
) {
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    // The largest output number `{n}` in a `/gb-{child_pid}-{n}-{label}`
    // name a forwarded response carried. The child numbers its outputs in
    // order and runs one batch at a time, so a larger number is an output
    // no response named.
    let mut forwarded_max: Option<u32> = None;
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => break, // EOF — child exited
            Ok(_) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                // Pop the matching in-flight record from the front. The child
                // processes batches serially so responses arrive in submission
                // order; pop_front matches the response to its sender.
                let inflight = in_flight_ids
                    .lock()
                    .expect("in_flight_ids mutex")
                    .pop_front();
                let mut resp = serde_json::from_str::<Response>(trimmed).unwrap_or_else(|e| {
                    Response::error(format!(
                        "Worker '{tool_name}' produced malformed response: {e}"
                    ))
                });
                // The line answers the batch in flight: one the parent could
                // not read, or a context error the child sent without an id,
                // still goes back under that batch's id
                if resp.batch_id.is_none() {
                    resp.batch_id = inflight.as_ref().and_then(|inf| inf.batch_id);
                }
                // Stamp the daemon-observed clocks onto the worker's metrics
                // object (the worker leaves them None). Only when the batch
                // opted in AND the worker actually produced metrics.
                if let Some(inf) = inflight {
                    if inf.metrics {
                        if let Some(m) = resp.metrics.as_mut() {
                            let now = Instant::now();
                            if let Some(recv) = inf.received_at {
                                m.t_dispatch_ms = Some(
                                    inf.dispatched_at
                                        .saturating_duration_since(recv)
                                        .as_millis() as u64,
                                );
                            }
                            m.t_worker_ms =
                                Some(now.saturating_duration_since(inf.dispatched_at).as_millis()
                                    as u64);
                        }
                    }
                }
                // The child deregistered its outputs after writing the line,
                // so the parent holds them for cleanup until main.rs has
                // written the response to the caller (`deregister_outputs`).
                for output in &resp.shm_outputs {
                    shm::register_for_cleanup(&output.name);
                    forwarded_max = forwarded_max.max(shm::output_number(&output.name, child_pid));
                }
                let send_result = response_tx.send(resp);
                in_flight.fetch_sub(1, Ordering::AcqRel);
                if send_result.is_err() {
                    break;
                }
            }
            Err(_) => break,
        }
    }

    // EOF or read error. Distinguish a parent-initiated graceful
    // shutdown (parent dropped stdin, set `closed`) from a real crash
    // (child died of its own accord with `closed == false`):
    //
    // - Graceful: nothing to do. Any pending batch_ids in flight will
    //   be drained by the coordinator's session-end drain loop; the
    //   parent's close() blocks on this thread's join.
    // - Crash: mark fingerprint_dead so future submits fail fast,
    //   emit error responses for every still-pending batch_id (the
    //   coordinator's drain loop counts on these landing), and sweep
    //   the child's segments that no forwarded response named.
    let was_closed_by_parent = closed.load(Ordering::Acquire);
    let pending: Vec<InFlight> = {
        let mut q = in_flight_ids.lock().expect("in_flight_ids mutex");
        q.drain(..).collect()
    };
    if !was_closed_by_parent {
        fingerprint_dead.store(true, Ordering::Release);
        for inf in pending {
            let mut r = Response::error(format!(
                "Worker '{tool_name}' subprocess (pid {child_pid}) exited \
                 unexpectedly mid-batch; restart gpl-boundary to recover \
                 this fingerprint"
            ));
            r.batch_id = inf.batch_id;
            let _ = response_tx.send(r);
            in_flight.fetch_sub(1, Ordering::AcqRel);
        }
        sweep_orphan_shm_for_pid(child_pid, forwarded_max);
    } else {
        // Graceful EOF: the reader consumed every response line before the
        // child exited on stdin-EOF, so nothing should remain in flight. A
        // non-empty queue here means a response went missing — a bug, not a
        // normal state — which would leave `in_flight` positive and wedge the
        // eviction sweeper. Catch it in debug/test builds; in release the
        // worker is being torn down anyway, so we don't panic the reader.
        debug_assert!(
            pending.is_empty(),
            "graceful shutdown left {} batch(es) unanswered in flight",
            pending.len()
        );
    }
}

/// Best-effort orphan-shm sweep for a dead worker subprocess. On Linux,
/// POSIX shm names map onto `/dev/shm/<name>` files; we readdir the
/// directory and unlink anything matching `gb-{child_pid}-*`, except
/// the outputs a forwarded response named (output number at most
/// `forwarded_max`): those are the caller's to read and unlink. macOS
/// has no analogous filesystem view of POSIX shm, so we skip — miint's
/// PID-staleness sweep is the remaining safety net there.
fn sweep_orphan_shm_for_pid(child_pid: u32, forwarded_max: Option<u32>) {
    #[cfg(target_os = "linux")]
    {
        let prefix = format!("gb-{child_pid}-");
        let entries = match std::fs::read_dir("/dev/shm") {
            Ok(d) => d,
            Err(_) => return,
        };
        for entry in entries.flatten() {
            let name = match entry.file_name().into_string() {
                Ok(n) => n,
                Err(_) => continue,
            };
            if !name.starts_with(&prefix) {
                continue;
            }
            let answered = shm::output_number(&name, child_pid)
                .is_some_and(|n| forwarded_max.is_some_and(|max| n <= max));
            if answered {
                continue;
            }
            if let Ok(c) = std::ffi::CString::new(format!("/{name}")) {
                unsafe {
                    libc::shm_unlink(c.as_ptr());
                }
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (child_pid, forwarded_max);
    }
}

/// Remove the batch submitted as `seq` from the in-flight queue, if it is
/// still there. False means the reader already took it: it answered the
/// batch, as a response or in a crash's drain.
fn withdraw(in_flight_ids: &Mutex<std::collections::VecDeque<InFlight>>, seq: u64) -> bool {
    let mut queue = in_flight_ids.lock().expect("in_flight_ids mutex");
    match queue.iter().position(|inf| inf.seq == seq) {
        Some(i) => queue.remove(i).is_some(),
        None => false,
    }
}

impl Worker for SubprocessWorker {
    fn submit(&self, batch: BatchRequest) {
        if self.closed.load(Ordering::Acquire) {
            let mut r = Response::error(format!(
                "Worker for tool '{}' has been closed",
                self.tool_name
            ));
            r.batch_id = batch.batch_id;
            let _ = self.response_tx.send(r);
            return;
        }

        if self.fingerprint_dead.load(Ordering::Acquire) {
            // The reader thread observed the child crash. There is no
            // auto-respawn, so every later submit fails fast until the
            // daemon restarts.
            let mut r = Response::error(format!(
                "Worker for tool '{}' is dead (subprocess crashed); \
                 restart gpl-boundary to recover this fingerprint",
                self.tool_name
            ));
            r.batch_id = batch.batch_id;
            let _ = self.response_tx.send(r);
            return;
        }

        let line = match serde_json::to_string(&batch) {
            Ok(s) => s,
            Err(e) => {
                let mut r = Response::error(format!("Failed to serialize batch: {e}"));
                r.batch_id = batch.batch_id;
                let _ = self.response_tx.send(r);
                return;
            }
        };

        self.last_used_ms.store(now_epoch_ms(), Ordering::Relaxed);
        // Order of bookkeeping: increment in_flight, push the batch_id
        // for the reader thread to match against, then write to stdin.
        // If the write fails, undo both, unless the reader has already
        // answered the batch (see the rollback below). This ordering means the
        // reader thread always finds the batch_id in the queue when a
        // response (or a crash drain) processes it.
        self.in_flight.fetch_add(1, Ordering::AcqRel);
        let batch_id = batch.batch_id;
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        let inflight = InFlight {
            seq,
            batch_id,
            received_at: batch.received_at,
            // Stamped here, immediately before the stdin write below, so
            // t_worker_ms measures from hand-off to the child.
            dispatched_at: Instant::now(),
            metrics: batch.metrics,
        };
        self.in_flight_ids
            .lock()
            .expect("in_flight_ids mutex")
            .push_back(inflight);

        let send_result = {
            let mut guard = self
                .stdin
                .lock()
                .expect("SubprocessWorker stdin mutex poisoned");
            match guard.as_mut() {
                Some(stdin) => stdin
                    .write_all(line.as_bytes())
                    .and_then(|_| stdin.write_all(b"\n"))
                    .and_then(|_| stdin.flush()),
                None => Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "stdin already closed",
                )),
            }
        };

        // Roll back: the child never got this batch, so answer it here,
        // unless the reader already did. A write fails when the child has
        // exited, and the reader may have seen that EOF first and drained
        // the queue, answering this batch and lowering `in_flight` itself.
        if let Err(e) = send_result {
            if !withdraw(&self.in_flight_ids, seq) {
                return;
            }
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
            let mut r = Response::error(format!(
                "Failed to send batch to worker '{}': {e}",
                self.tool_name
            ));
            r.batch_id = batch_id;
            let _ = self.response_tx.send(r);
        }
    }

    fn last_used(&self) -> Instant {
        let now_ms = now_epoch_ms();
        let last_ms = self.last_used_ms.load(Ordering::Relaxed);
        let elapsed_ms = now_ms.saturating_sub(last_ms);
        Instant::now() - std::time::Duration::from_millis(elapsed_ms)
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);

        // Drop stdin → child sees EOF → exits gracefully (running C destroy
        // via Drop). Idempotent.
        if let Ok(mut guard) = self.stdin.lock() {
            *guard = None;
        }

        // Reap the child first with a kill-on-timeout. A wedged child
        // (bowtie2 hang, deadlock in user code) would otherwise block
        // the reader thread's `read_line` forever — `close_all` calls
        // us, the parent's drain phase already gave the worker its
        // 60-second drain budget upstream, so anything still alive at
        // this point is misbehaving and gets the hammer. Polling
        // try_wait + sleep keeps the implementation portable
        // (no SIGCHLD handler) at the cost of the polling interval.
        const SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(5);
        if let Ok(mut child_guard) = self.child.lock() {
            if let Some(mut child) = child_guard.take() {
                let deadline = std::time::Instant::now() + SHUTDOWN_GRACE;
                loop {
                    match child.try_wait() {
                        Ok(Some(_)) => break, // exited cleanly
                        Ok(None) => {
                            if std::time::Instant::now() >= deadline {
                                let _ = child.kill();
                                let _ = child.wait();
                                break;
                            }
                            std::thread::sleep(std::time::Duration::from_millis(25));
                        }
                        Err(_) => {
                            let _ = child.kill();
                            let _ = child.wait();
                            break;
                        }
                    }
                }
            }
        }

        // Now the child is gone (gracefully or via kill), the reader
        // thread's `read_line` will see EOF and exit.
        if let Ok(mut handle) = self.reader.lock() {
            if let Some(h) = handle.take() {
                let _ = h.join();
            }
        }
    }

    fn in_flight(&self) -> u32 {
        self.in_flight.load(Ordering::Acquire)
    }

    fn kind(&self) -> WorkerKind {
        WorkerKind::Subprocess
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::{GplTool, StreamingContext, ToolDescription, ToolOutput};
    use arrow::record_batch::RecordBatch;

    fn make_response_channel() -> (ResponseTx, mpsc::Receiver<Response>) {
        mpsc::channel()
    }

    /// A streaming context whose every batch panics.
    struct PanickingContext;

    impl StreamingContext for PanickingContext {
        fn run_batch(&mut self, _input: Vec<RecordBatch>) -> Result<ToolOutput, String> {
            panic!("the test context panics");
        }
    }

    /// A tool that panics when its batch's config asks it to.
    struct PanicsOnRequest;

    impl GplTool for PanicsOnRequest {
        fn name(&self) -> &str {
            "panicky"
        }

        fn version(&self) -> String {
            "0.0.1".to_string()
        }

        fn schema_version(&self) -> u32 {
            1
        }

        fn describe(&self) -> ToolDescription {
            ToolDescription {
                name: "panicky",
                version: self.version(),
                schema_version: 1,
                describe_version: 1,
                description: "Panics on request",
                config_params: vec![],
                input_schema: vec![],
                outputs: vec![],
                response_metadata: vec![],
            }
        }

        fn execute(
            &self,
            config: &serde_json::Value,
            _input: Vec<RecordBatch>,
        ) -> Result<ToolOutput, String> {
            if config["panic"] == true {
                panic!("asked to panic");
            }
            Ok(ToolOutput {
                outputs: vec![],
                result: serde_json::json!({}),
            })
        }
    }

    /// Run `runner` on a worker thread over one batch per config, in
    /// order, and return the responses, checking each batch is answered
    /// and `in_flight` returns to zero, so the worker can be evicted.
    fn answers(runner: Runner, configs: &[serde_json::Value]) -> Vec<Response> {
        let (response_tx, response_rx) = make_response_channel();
        let (tx, rx) = mpsc::channel::<BatchRequest>();
        let in_flight = Arc::new(AtomicU32::new(configs.len() as u32));
        // The batches must reach the tool: give them a readable input
        let name = crate::test_util::shm::unique_shm_name("wk-panic");
        let input = crate::test_util::shm::write_arrow_to_shm(
            &name,
            &crate::test_util::prodigal_batch(&["c1"], &["ACGT"]),
        );
        let thread = {
            let in_flight = Arc::clone(&in_flight);
            thread::spawn(move || {
                worker_thread_main(
                    rx,
                    Some(runner),
                    1,
                    "panicky".to_string(),
                    response_tx,
                    in_flight,
                )
            })
        };
        for (batch_id, config) in (1..).zip(configs) {
            tx.send(BatchRequest {
                tool: "panicky".to_string(),
                config: config.clone(),
                shm_input: name.clone(),
                shm_input_size: input.len(),
                batch_id: Some(batch_id),
                metrics: false,
                received_at: None,
            })
            .unwrap();
        }
        let responses: Vec<Response> = (1..=configs.len() as u64)
            .map(|batch_id| {
                let response = response_rx
                    .recv_timeout(std::time::Duration::from_secs(2))
                    .unwrap_or_else(|e| panic!("batch {batch_id} got no response: {e}"));
                assert_eq!(response.batch_id, Some(batch_id));
                response
            })
            .collect();
        // The thread lowers in_flight after it sends a response: join first
        drop(tx);
        thread.join().expect("the worker thread exits cleanly");
        assert_eq!(in_flight.load(Ordering::Acquire), 0);
        responses
    }

    /// A batch whose handling panics is answered with an error, and the
    /// streaming context is dropped, so the next batch fails fast.
    #[test]
    fn test_a_panicking_tool_call_still_answers_its_batch() {
        let context = Runner::Streaming(Box::new(PanickingContext));
        let responses = answers(context, &[serde_json::json!({}), serde_json::json!({})]);
        let errors: Vec<String> = (responses.into_iter())
            .map(|r| r.error.expect("an error response"))
            .collect();
        assert!(
            errors[0].contains("panicked handling this batch: the test context panics"),
            "{}",
            errors[0]
        );
        assert!(
            errors[1].contains("no streaming context: an earlier batch panicked"),
            "{}",
            errors[1]
        );
    }

    /// A per-batch runner holds no state: after a batch panics, the next
    /// runs the tool afresh.
    #[test]
    fn test_a_per_batch_runner_runs_on_after_a_panic() {
        let tool = Runner::PerBatch(Box::new(PanicsOnRequest));
        let configs = [serde_json::json!({"panic": true}), serde_json::json!({})];
        let responses = answers(tool, &configs);
        let error = responses[0].error.as_deref().expect("an error response");
        assert!(
            error.contains("panicked handling this batch: asked to panic"),
            "{error}"
        );
        assert!(responses[1].success, "{:?}", responses[1].error);
    }

    #[test]
    fn test_in_process_slot_unknown_tool_errors() {
        let (tx, _rx) = make_response_channel();
        let result = InProcessSlot::new("not-a-real-tool", &serde_json::json!({}), tx);
        match result {
            Ok(_) => panic!("Expected unknown-tool error"),
            Err(resp) => {
                assert!(!resp.success);
                assert!(resp.error.as_ref().unwrap().contains("Unknown tool"));
            }
        }
    }

    #[test]
    fn test_in_process_slot_non_streaming_runs_per_batch() {
        // FastTree's `create_streaming_context` returns `Ok(None)`, so the
        // slot's worker thread runs the tool per batch. We verify by
        // submitting a batch with a bogus segment and observing the error
        // response — plus checking `streaming_supported` directly.
        let (tx, rx) = make_response_channel();
        let slot = InProcessSlot::new(
            "fasttree",
            &serde_json::json!({"seq_type": "nucleotide"}),
            tx,
        )
        .unwrap();
        assert!(!slot.streaming_supported);

        slot.submit(BatchRequest {
            tool: "fasttree".to_string(),
            config: serde_json::json!({"seq_type": "nucleotide"}),
            shm_input: "/gb-does-not-exist".to_string(),
            shm_input_size: 0,
            batch_id: Some(99),
            metrics: false,
            received_at: None,
        });

        let response = rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("Worker should produce a response");
        assert!(!response.success);
        assert_eq!(response.batch_id, Some(99));

        slot.close();
    }

    #[test]
    fn test_in_process_slot_close_is_idempotent() {
        let (tx, _rx) = make_response_channel();
        let slot = InProcessSlot::new(
            "fasttree",
            &serde_json::json!({"seq_type": "nucleotide"}),
            tx,
        )
        .unwrap();
        slot.close();
        slot.close(); // must not panic or deadlock
    }

    #[test]
    fn test_in_process_slot_submit_after_close_errors() {
        let (tx, rx) = make_response_channel();
        let slot = InProcessSlot::new("prodigal", &serde_json::json!({"meta_mode": true}), tx)
            .expect("Prodigal meta_mode streaming-context init should succeed");
        slot.close();
        slot.submit(BatchRequest {
            tool: "prodigal".to_string(),
            config: serde_json::json!({"meta_mode": true}),
            shm_input: "/gb-does-not-exist".to_string(),
            shm_input_size: 0,
            batch_id: Some(7),
            metrics: false,
            received_at: None,
        });
        let response = rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("submit-after-close must still emit a response");
        assert!(!response.success);
        assert_eq!(response.batch_id, Some(7));
        assert!(
            response
                .error
                .as_ref()
                .map(|e| e.contains("closed"))
                .unwrap_or(false),
            "Expected 'closed' error, got: {:?}",
            response.error
        );
    }

    /// A queue entry for a batch submitted as `seq`.
    fn queued(seq: u64, batch_id: Option<u64>) -> InFlight {
        InFlight {
            seq,
            batch_id,
            received_at: None,
            dispatched_at: Instant::now(),
            metrics: false,
        }
    }

    /// Feed a subprocess worker's reader the child's stdout `lines`, with
    /// `batch_ids` in flight in that order, as a worker the parent closed,
    /// and return what it forwarded. Checks `in_flight` returned to zero:
    /// every batch was answered.
    fn forwarded(lines: &str, batch_ids: &[Option<u64>], child_pid: u32) -> Vec<Response> {
        let (response_tx, response_rx) = make_response_channel();
        let in_flight = Arc::new(AtomicU32::new(batch_ids.len() as u32));
        let queue = (0..)
            .zip(batch_ids)
            .map(|(seq, &batch_id)| queued(seq, batch_id))
            .collect::<std::collections::VecDeque<_>>();
        let queue = Arc::new(Mutex::new(queue));
        subprocess_reader_main(
            lines.as_bytes(),
            response_tx,
            "child-tool".to_string(),
            Arc::clone(&in_flight),
            Arc::clone(&queue),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(true)),
            child_pid,
        );
        assert_eq!(in_flight.load(Ordering::Acquire), 0);
        response_rx.try_iter().collect()
    }

    /// A line the parent cannot parse is still the answer to the batch in
    /// flight: the error carries that batch's id.
    #[test]
    fn test_a_malformed_child_response_keeps_its_batch_id() {
        let responses = forwarded("not json\n", &[Some(7)], 0);
        assert_eq!(responses.len(), 1);
        let response = &responses[0];
        assert!(!response.success);
        assert!(
            (response.error.as_deref()).is_some_and(|e| e.contains("malformed response")),
            "{:?}",
            response.error
        );
        assert_eq!(response.batch_id, Some(7));
    }

    /// A response the child sent without a batch id (its context failed to
    /// open) answers the batch in flight, and carries that batch's id.
    #[test]
    fn test_a_child_response_without_a_batch_id_answers_the_batch_in_flight() {
        let line = r#"{"success":false,"error":"Index error"}"#;
        let responses = forwarded(&format!("{line}\n"), &[Some(4)], 0);
        assert_eq!(responses.len(), 1);
        assert_eq!(responses[0].error.as_deref(), Some("Index error"));
        assert_eq!(responses[0].batch_id, Some(4));
    }

    /// A failed send answers its batch only if the batch is still in
    /// flight: once the reader has drained it (the child died), the reader
    /// answered it, and a second answer and a second decrement are wrong.
    #[test]
    fn test_a_failed_send_withdraws_its_batch_only_while_in_flight() {
        let queue = Mutex::new(std::collections::VecDeque::from([
            queued(1, Some(1)),
            queued(2, Some(2)),
        ]));
        assert!(withdraw(&queue, 2), "batch 2 is still in flight");
        assert!(!withdraw(&queue, 2), "batch 2 was already withdrawn");
        assert!(!withdraw(&queue, 3), "batch 3 was drained by the reader");
        let left: Vec<u64> = queue.lock().unwrap().iter().map(|inf| inf.seq).collect();
        assert_eq!(left, [1]);
    }

    /// A worker closed with a batch still queued (a submit racing the
    /// eviction's `close`, or a wedged child killed at shutdown) still
    /// answers it: a failed send leaves the answer to the reader once the
    /// reader has taken the batch.
    #[test]
    fn test_a_closed_worker_answers_a_batch_left_in_flight() {
        let responses = forwarded("", &[Some(8)], 0);
        assert_eq!(responses.len(), 1, "{responses:?}");
        assert!(!responses[0].success);
        assert_eq!(responses[0].batch_id, Some(8));
    }

    /// A send that fails while its batch is still queued (the child has
    /// exited and the reader has not drained the queue yet) answers the
    /// batch once, and `in_flight` returns to zero.
    #[test]
    fn test_a_failed_send_answers_its_batch_once() {
        let mut exited = Command::new("true")
            .stdin(Stdio::piped())
            .spawn()
            .expect("spawn true");
        let stdin = exited.stdin.take();
        exited.wait().expect("true exits");
        let (response_tx, response_rx) = make_response_channel();
        let worker = SubprocessWorker {
            stdin: Mutex::new(stdin),
            reader: Mutex::new(None),
            child: Mutex::new(None),
            child_pid: 0,
            response_tx,
            last_used_ms: AtomicU64::new(0),
            closed: Arc::new(AtomicBool::new(false)),
            fingerprint_dead: Arc::new(AtomicBool::new(false)),
            in_flight_ids: Arc::new(Mutex::new(std::collections::VecDeque::new())),
            in_flight: Arc::new(AtomicU32::new(0)),
            next_seq: AtomicU64::new(0),
            tool_name: "child-tool".to_string(),
        };
        worker.submit(BatchRequest {
            tool: "child-tool".to_string(),
            config: serde_json::json!({}),
            shm_input: "/gb-does-not-exist".to_string(),
            shm_input_size: 0,
            batch_id: Some(5),
            metrics: false,
            received_at: None,
        });
        let responses: Vec<Response> = response_rx.try_iter().collect();
        assert_eq!(responses.len(), 1, "{responses:?}");
        assert_eq!(responses[0].batch_id, Some(5));
        assert!(
            (responses[0].error.as_deref()).is_some_and(|e| e.contains("Failed to send batch")),
            "{:?}",
            responses[0].error
        );
        assert_eq!(worker.in_flight(), 0);
        assert!(worker.in_flight_ids.lock().unwrap().is_empty());
    }

    /// The parent registers the child's outputs for cleanup as it forwards
    /// them, so a signal before main.rs writes the response unlinks them;
    /// main.rs deregisters them after the write.
    #[test]
    fn test_a_forwarded_child_output_stays_registered_until_written() {
        let _lock = crate::shm::REGISTRY_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        // The child's name; pid 0 is never a process, so nothing is unlinked
        let name = "/gb-0-5-fwd";
        let line = format!(
            r#"{{"success":true,"batch_id":3,"shm_outputs":[{{"name":"{name}","label":"fwd","size":8}}]}}"#
        );
        let responses = forwarded(&format!("{line}\n"), &[Some(3)], 0);
        let registered = crate::shm::is_registered(name);
        crate::shm::deregister_cleanup(name);
        assert_eq!(responses.len(), 1);
        assert_eq!(responses[0].shm_outputs[0].name, name);
        assert!(registered, "{name} was forwarded unregistered");
    }
}
