//! One batch's run, shared by the native front end (`frontend`) and the
//! WebAssembly module (`module`): the input decoded in place, the tool
//! called, and its outputs written to a sink, all or none (`run`); and the
//! runner a fingerprint's batches run on, guarded against a panic
//! (`Guarded`).

use crate::arrow_ipc::decode_stream;
use crate::tools::{Runner, ToolOutput};
use arrow::buffer::Buffer;
use arrow::record_batch::RecordBatch;
use std::panic::{catch_unwind, AssertUnwindSafe};

/// Where a batch's outputs go. Each is written in turn; a sink dropped
/// before `finish` discards those it wrote, so a batch whose second write
/// fails leaves no first output behind.
pub trait OutputSink {
    /// The written outputs, for the reply.
    type Written;

    /// Write one output, under its label.
    fn write(&mut self, batch: &RecordBatch, label: &str) -> Result<(), String>;

    /// The outputs written, now the caller's.
    fn finish(self) -> Self::Written;
}

/// Decode the Arrow stream `input` in place, run `call` on its batches and
/// write each output to `sink`: the call's result JSON and the outputs, or
/// the first error (decoding, the call, a write), with nothing written
/// kept. An input that cannot be decoded fails before `call` runs.
pub fn run<S: OutputSink>(
    input: Buffer,
    mut sink: S,
    call: impl FnOnce(Vec<RecordBatch>) -> Result<ToolOutput, String>,
) -> Result<(serde_json::Value, S::Written), String> {
    let input = decode_stream(input)?;
    let ToolOutput { outputs, result } = call(input)?;
    for (label, batch) in outputs {
        sink.write(&batch, label)?;
    }
    Ok((result, sink.finish()))
}

/// A panic's message, when it has one.
pub fn panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("(no message)")
}

/// The runner a fingerprint's batches run on, one at a time, guarded
/// against a panic while a batch is handled (decoding it, the tool call,
/// writing its outputs): the panic becomes the batch's error. A streaming
/// context, which the panic may have left mid-update, is dropped, so later
/// batches fail fast; a per-batch runner holds no state, and runs on.
/// Dropping a `Guarded` drops its runner, and a streaming context's C
/// `destroy` runs.
pub struct Guarded {
    runner: Option<Runner>,
    tool: String,
}

impl Guarded {
    pub fn new(runner: Runner, tool: &str) -> Self {
        Self {
            runner: Some(runner),
            tool: tool.to_string(),
        }
    }

    /// Handle one batch with the runner: `handle`'s value; or an error, if
    /// `handle` panics or an earlier panic dropped the streaming context.
    pub fn handle<T>(&mut self, handle: impl FnOnce(&mut Runner) -> T) -> Result<T, String> {
        let Some(runner) = self.runner.as_mut() else {
            return Err(format!(
                "Tool '{}' has no streaming context: an earlier batch panicked",
                self.tool
            ));
        };
        let handled = catch_unwind(AssertUnwindSafe(|| handle(runner)));
        handled.map_err(|payload| {
            if matches!(self.runner, Some(Runner::Streaming(_))) {
                // Dropped under a guard too, so that a context whose drop
                // panics as well is gone all the same.
                let context = self.runner.take();
                let _ = catch_unwind(AssertUnwindSafe(|| drop(context)));
            }
            format!(
                "Tool '{}' panicked handling this batch: {}",
                self.tool,
                panic_message(payload.as_ref())
            )
        })
    }

    /// Whether a panic dropped the streaming context, so that every batch
    /// fails fast.
    #[cfg_attr(not(any(target_os = "emscripten", test)), allow(dead_code))]
    pub fn is_dead(&self) -> bool {
        self.runner.is_none()
    }
}
