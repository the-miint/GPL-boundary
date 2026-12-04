//! Shared Arrow IPC helpers for reading and writing RecordBatches via POSIX
//! shared memory.
//!
//! ## Output: a sparse-mmap writer, with no copy of the whole stream
//!
//! `ShmWriter` reserves a large virtual region (default 1 GiB, override via
//! `GPL_BOUNDARY_MAX_SHM_BYTES`) backed by a sparse `shm_open` segment. POSIX
//! shm objects on Linux and macOS are sparse — physical pages are only
//! allocated on first touch — so the reservation is virtually free. The
//! Arrow `StreamWriter` writes directly into the mapping; on `finish()` we
//! `munmap` and `close`. There is exactly one `mmap`, no remaps during
//! writing, and no copy of the whole stream: Arrow's encoder builds each
//! message in a buffer of its own, which it writes into the mapping.
//!
//! The segment's reported file size stays at the over-allocated reservation,
//! not the actual byte count written. **The reader must use the explicit
//! `size` field returned in the protocol response — not `fstat` — to size
//! its mapping.** Linux historically allowed shrinking via a second
//! `ftruncate` at finish time, but POSIX shm on macOS only permits a single
//! `ftruncate` to set the initial size; subsequent calls return EINVAL. The
//! protocol's `size` field is the canonical, cross-platform source of truth.
//!
//! ## Reading: zero-copy reader via `Buffer::from_custom_allocation`
//!
//! The front end (`crate::frontend`) reads a segment in two steps:
//! `map_shm` maps the segment as a `Buffer`, and `decode_stream` decodes
//! the batches from any `Buffer`, shared memory or not (tests read output
//! segments the same way). `map_shm` takes an explicit `size`: callers must
//! supply the data length out-of-band (from `BatchRequest::shm_input_size`
//! for inputs, or `ShmOutput::size` for outputs). `fstat` does not size the
//! mapping — Darwin POSIX shm has unreliable `fstat` semantics, and
//! gpl-boundary's own outputs are over-allocated to a sparse-mmap
//! reservation — and only refuses a size past the segment's end.
//!
//! `map_shm` opens a `ReadOnlyShm` (a Sync-by-construction wrapper around
//! an `O_RDONLY` + `PROT_READ` mmap) and wraps it as an
//! `arrow::buffer::Buffer` whose Arc-counted owner is the mmap itself.
//! `decode_stream` decodes with `StreamDecoder::with_require_alignment(true)`,
//! which enforces that buffer bodies are aligned in place — forcing the
//! decoder to error out rather than silently fall back to allocate +
//! memcpy on misalignment — and it refuses a stream without its EOS
//! marker. The mmap stays alive until the last batch (and any column it
//! carries) is dropped, even after `shm_unlink`.
//!
//! `decode_stream` and `encode_stream` work on any buffer and writer, and
//! are built for WebAssembly too, which has no POSIX shared memory; the
//! rest is the native front end's.

use arrow::buffer::Buffer;
use arrow::ipc::reader::StreamDecoder;
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;
use std::io::Write;

#[cfg(not(target_os = "emscripten"))]
use {
    crate::batch::OutputSink,
    crate::protocol::ShmOutput,
    crate::shm::{ReadOnlyShm, SharedMemory},
    arrow::alloc::Allocation,
    std::ffi::CString,
    std::io,
    std::os::raw::{c_int, c_void},
    std::ptr::NonNull,
    std::sync::Arc,
};

/// Default upper bound on the virtual reservation per output shm. POSIX shm
/// segments are sparse — physical pages are allocated only on touch — so a
/// 1 GiB ceiling is essentially free for normal-sized outputs and accommodates
/// any realistic miint workload. Stress tests can lower this via the
/// `GPL_BOUNDARY_MAX_SHM_BYTES` env var.
#[cfg(not(target_os = "emscripten"))]
const DEFAULT_MAX_SHM_BYTES: usize = 1 << 30;

/// Resolve the per-writer capacity ceiling from the environment, falling back
/// to `DEFAULT_MAX_SHM_BYTES`.
#[cfg(not(target_os = "emscripten"))]
fn default_max_shm_bytes() -> usize {
    std::env::var("GPL_BOUNDARY_MAX_SHM_BYTES")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(DEFAULT_MAX_SHM_BYTES)
}

// ---------------------------------------------------------------------------
// ShmWriter — sparse-mmap output writer
// ---------------------------------------------------------------------------

/// A `std::io::Write` adapter that streams bytes directly into a POSIX shm
/// region, with no copy of the whole stream. Used by
/// `write_batch_to_output_shm` to drive Arrow's `StreamWriter` straight at
/// shared memory.
///
/// Lifecycle:
/// - `new(label)` — opens shm, reserves `max_capacity` virtual bytes, mmaps,
///   and registers the name for signal-handler cleanup.
/// - `Write::write` — copies bytes into the mapping at the current write
///   offset; returns `WriteZero` if the write would exceed `max_capacity`.
/// - `finish(self)` — munmaps, closes the fd, and returns a `ShmOutput`
///   carrying the exact `written` byte count. The segment is left at its
///   `max_capacity` reservation (no second `ftruncate` — Darwin POSIX shm
///   forbids it); the reader must use `ShmOutput::size`, not `fstat`, to
///   size its mapping. The shm remains linked for the reader; the
///   cleanup-registry deregister happens in `daemon.rs` after the JSON
///   response is on stdout.
/// - `Drop` (without `finish`) — munmaps, closes, deregisters cleanup, and
///   `shm_unlink`s. Used to clean up after a write error or an aborted
///   transaction.
#[cfg(not(target_os = "emscripten"))]
pub struct ShmWriter {
    fd: c_int,
    ptr: *mut u8,
    max_capacity: usize,
    written: usize,
    name: String,
    label: String,
    finished: bool,
}

// SAFETY: ShmWriter owns its mapping and fd; no shared interior pointers
// escape. Send/Sync mirror SharedMemory's bounds.
#[cfg(not(target_os = "emscripten"))]
unsafe impl Send for ShmWriter {}

#[cfg(not(target_os = "emscripten"))]
impl ShmWriter {
    pub fn new(label: &str) -> io::Result<Self> {
        Self::new_with_capacity(label, default_max_shm_bytes())
    }

    pub fn new_with_capacity(label: &str, max_capacity: usize) -> io::Result<Self> {
        let name = crate::shm::output_shm_name(label)?;
        let c_name = CString::new(name.as_str())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

        // Register early so a signal between shm_open and the end of new()
        // still results in cleanup. The registry is signal-safe enough that
        // a duplicate unlink at end of new() (on error) is harmless.
        crate::shm::register_for_cleanup(&name);

        // SAFETY: libc FFI. On any failure path between shm_open and
        // returning Ok, we shm_unlink and deregister to leave no trace.
        unsafe {
            let fd = libc::shm_open(
                c_name.as_ptr(),
                libc::O_CREAT | libc::O_RDWR | libc::O_EXCL,
                0o600,
            );
            if fd < 0 {
                let err = io::Error::last_os_error();
                crate::shm::deregister_cleanup(&name);
                return Err(err);
            }

            if libc::ftruncate(fd, max_capacity as libc::off_t) < 0 {
                let err = io::Error::last_os_error();
                libc::close(fd);
                let _ = SharedMemory::unlink(&name);
                return Err(err);
            }

            let ptr = libc::mmap(
                std::ptr::null_mut(),
                max_capacity,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd,
                0,
            );
            if ptr == libc::MAP_FAILED {
                let err = io::Error::last_os_error();
                libc::close(fd);
                let _ = SharedMemory::unlink(&name);
                return Err(err);
            }

            Ok(Self {
                fd,
                ptr: ptr as *mut u8,
                max_capacity,
                written: 0,
                name,
                label: label.to_string(),
                finished: false,
            })
        }
    }

    /// Consume the writer: munmap, close, and return a `ShmOutput`
    /// carrying the exact `written` byte count. The segment itself is
    /// left at the `max_capacity` reservation — Darwin POSIX shm
    /// forbids a second `ftruncate`, so the segment's reported size
    /// is not the data length on either platform. The reader must
    /// honor `ShmOutput::size` rather than `fstat` (see `map_shm`).
    ///
    /// The shm remains linked; the caller (typically
    /// `write_batch_to_output_shm`) passes ownership of cleanup to
    /// miint via the response and to the signal-handler registry
    /// until `daemon.rs` deregisters after stdout flush.
    pub fn finish(mut self) -> io::Result<ShmOutput> {
        let written = self.written;
        let fd = self.fd;
        let ptr = self.ptr;
        let max_capacity = self.max_capacity;
        let name = std::mem::take(&mut self.name);
        let label = std::mem::take(&mut self.label);
        // Mark finished BEFORE doing any work so Drop won't double-cleanup
        // even if the calls below panic.
        self.finished = true;

        // SAFETY: ptr/fd are owned by self; no other references exist.
        unsafe {
            if libc::munmap(ptr as *mut c_void, max_capacity) < 0 {
                let err = io::Error::last_os_error();
                // Best-effort cleanup of the now-orphaned fd and name.
                libc::close(fd);
                let _ = SharedMemory::unlink(&name);
                return Err(err);
            }
            libc::close(fd);
        }

        Ok(ShmOutput::new(name, label, written))
    }
}

#[cfg(not(target_os = "emscripten"))]
impl Write for ShmWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let remaining = self.max_capacity.saturating_sub(self.written);
        if buf.len() > remaining {
            // We could partially write up to `remaining`, but Arrow's
            // StreamWriter expects all-or-nothing for record batch bodies —
            // a short write would corrupt the stream. Return WriteZero so
            // the caller sees a clear failure.
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                format!(
                    "ShmWriter capacity exhausted: would write {} bytes but only \
                     {} of {} remain (raise GPL_BOUNDARY_MAX_SHM_BYTES if needed)",
                    buf.len(),
                    remaining,
                    self.max_capacity,
                ),
            ));
        }
        // SAFETY: ptr is valid for max_capacity bytes; written + buf.len() ≤
        // max_capacity by the check above.
        unsafe {
            std::ptr::copy_nonoverlapping(buf.as_ptr(), self.ptr.add(self.written), buf.len());
        }
        self.written += buf.len();
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        // Memory-mapped — no buffer to flush.
        Ok(())
    }
}

#[cfg(not(target_os = "emscripten"))]
impl Drop for ShmWriter {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        // Error / panic / abandoned-transaction path: tear down everything
        // we own. The shm segment was never handed off, so unlink it and
        // remove from the cleanup registry.
        unsafe {
            if !self.ptr.is_null() {
                libc::munmap(self.ptr as *mut c_void, self.max_capacity);
            }
            if self.fd >= 0 {
                libc::close(self.fd);
            }
            if !self.name.is_empty() {
                let _ = SharedMemory::unlink(&self.name);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Public write/read API
// ---------------------------------------------------------------------------

/// Serialize a RecordBatch to Arrow IPC stream format directly into a new
/// POSIX shm region (`encode_stream` into a `ShmWriter`). The returned `ShmOutput`
/// names the segment, its label, and the exact byte count written.
///
/// The segment is registered for signal-handler cleanup when it is
/// created; `daemon.rs` deregisters it once the response naming it is on
/// stdout.
#[cfg(not(target_os = "emscripten"))]
pub fn write_batch_to_output_shm(batch: &RecordBatch, label: &str) -> Result<ShmOutput, String> {
    let mut writer =
        ShmWriter::new(label).map_err(|e| format!("Failed to create output shm: {e}"))?;
    encode_stream(&mut writer, batch)?;
    writer
        .finish()
        .map_err(|e| format!("Failed to finalize output shm: {e}"))
}

/// Write `batch` to `writer` as an Arrow IPC stream (the schema, the
/// batch, the end-of-stream marker), and return the writer. A writer's
/// error fails the encoding: the stream it holds is then incomplete.
pub fn encode_stream<W: Write>(writer: W, batch: &RecordBatch) -> Result<W, String> {
    let mut stream = StreamWriter::try_new(writer, &batch.schema())
        .map_err(|e| format!("Failed to create Arrow IPC writer: {e}"))?;
    stream
        .write(batch)
        .map_err(|e| format!("Failed to write Arrow batch: {e}"))?;
    // Writes the end-of-stream marker first.
    stream
        .into_inner()
        .map_err(|e| format!("Failed to finish Arrow IPC stream: {e}"))
}

/// A response's output segments, all or none: dropped before `finish`,
/// it unlinks those written so far, so a batch whose second write fails
/// leaves no first segment behind.
#[cfg(not(target_os = "emscripten"))]
#[derive(Default)]
pub struct ShmOutputs(Vec<ShmOutput>);

#[cfg(not(target_os = "emscripten"))]
impl OutputSink for ShmOutputs {
    /// The segments, for the response, which hands them to the caller.
    type Written = Vec<ShmOutput>;

    /// Write a batch to a new output segment (`write_batch_to_output_shm`).
    fn write(&mut self, batch: &RecordBatch, label: &str) -> Result<(), String> {
        self.0.push(write_batch_to_output_shm(batch, label)?);
        Ok(())
    }

    fn finish(mut self) -> Vec<ShmOutput> {
        std::mem::take(&mut self.0)
    }
}

#[cfg(not(target_os = "emscripten"))]
impl Drop for ShmOutputs {
    fn drop(&mut self) {
        for out in &self.0 {
            let _ = SharedMemory::unlink(&out.name);
        }
    }
}

/// Map the first `size` bytes of a segment read-only, as a `Buffer` that
/// owns the mapping. `size` must be the exact data byte count — for input
/// segments it comes from `BatchRequest::shm_input_size`, for output
/// segments from `ShmOutput::size`. Only that many bytes are mapped,
/// regardless of what `fstat` would report for the underlying shm fd.
///
/// `fstat` does not size the mapping (`ReadOnlyShm::open` uses it only to
/// refuse a size past the segment's end). Darwin POSIX shm has
/// inconsistent `fstat` semantics for our usage pattern (the segment is
/// either over-allocated by gpl-boundary's `ShmWriter`, or sized
/// correctly by the writer but `fstat` returns more than the data length
/// on macOS) — neither is a reliable size source. The protocol's
/// explicit size field is the canonical, cross-platform source of truth.
///
/// Zero-copy: the read-only mmap (`ReadOnlyShm`, which is `Send + Sync` by
/// construction — `O_RDONLY` + `PROT_READ` makes writes a SIGBUS) is
/// wrapped as an `arrow::buffer::Buffer` via `from_custom_allocation`,
/// with the mmap itself as the Arc-counted owner. The mapping survives for
/// as long as the buffer, or any batch or column decoded from it, is
/// alive — including across `shm_unlink`, since unlink only removes the
/// name.
///
/// A `size` of 0 maps nothing and gives an empty buffer; it is an error
/// against a segment that is not empty, as is a `size` past the segment's
/// end (`ReadOnlyShm::open`).
#[cfg(not(target_os = "emscripten"))]
pub fn map_shm(shm_name: &str, size: usize) -> Result<Buffer, String> {
    let shm = ReadOnlyShm::open(shm_name, size)
        .map_err(|e| format!("Failed to open shm '{shm_name}': {e}"))?;
    let len = shm.len();
    if len == 0 {
        return Ok(Buffer::from_vec(Vec::<u8>::new()));
    }

    let ptr = NonNull::new(shm.as_ptr() as *mut u8)
        .ok_or_else(|| format!("Mapped shm '{shm_name}' has null pointer"))?;

    // The Buffer's Arc-counted Allocation keeps `shm` alive for as long as
    // any batch buffer derived from this Buffer is alive.
    let allocation: Arc<dyn Allocation> = Arc::new(shm);
    // SAFETY: `ptr` / `len` cover a valid mmap region owned by `allocation`.
    // `from_custom_allocation` retains `allocation` via Arc; the mmap is not
    // unmapped until the Arc count drops to zero (i.e., all derived buffers
    // are dropped).
    Ok(unsafe { Buffer::from_custom_allocation(ptr, len, allocation) })
}

/// Decode an Arrow IPC stream into its batches, in order, without copying:
/// every array buffer is a slice of `stream`. An empty `stream` holds no
/// batches; any other must end with the EOS marker.
///
/// `StreamDecoder::with_require_alignment(true)` is the zero-copy gate:
/// with the default (false), the decoder silently allocates and copies
/// into an aligned buffer when an array body's offset
/// doesn't meet the type's natural alignment. Forcing strict alignment
/// turns any misalignment into a decode error so a regression to the slow
/// path is loud, not silent.
pub fn decode_stream(mut stream: Buffer) -> Result<Vec<RecordBatch>, String> {
    if stream.is_empty() {
        return Ok(Vec::new());
    }
    let mut decoder = StreamDecoder::new().with_require_alignment(true);
    let mut out = Vec::new();
    while !stream.is_empty() {
        match decoder
            .decode(&mut stream)
            .map_err(|e| format!("Failed to decode Arrow IPC: {e}"))?
        {
            Some(batch) => out.push(batch),
            None => break,
        }
    }
    const NO_EOS: &str = "Arrow IPC stream ended without EOS marker";
    decoder.finish().map_err(|e| format!("{NO_EOS}: {e}"))?;
    // `finish` also passes a stream that stops between two messages, so a
    // stream cut short at a batch boundary would lose its later batches.
    // Only a decoder past the EOS marker refuses a further byte.
    if decoder.decode(&mut Buffer::from_vec(vec![0u8])).is_ok() {
        return Err(NO_EOS.to_string());
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

// Decoding needs no shared memory, so these tests run on every target.
#[cfg(test)]
mod decode_tests {
    use super::*;
    use arrow::array::{Int32Array, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::ipc::writer::StreamWriter;
    use std::sync::Arc;

    /// Build a RecordBatch large enough that the IPC body cannot be confused
    /// with the small framing bytes — easily detects truncation, page-fault,
    /// or off-by-one issues.
    pub(super) fn make_large_batch(n_rows: usize, str_len: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Utf8, false),
        ]));
        let ids: Vec<i32> = (0..n_rows as i32).collect();
        let val = "x".repeat(str_len);
        let vals: Vec<&str> = (0..n_rows).map(|_| val.as_str()).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(StringArray::from(vals)),
            ],
        )
        .unwrap()
    }

    /// The bytes of an Arrow stream of `batches`, and how many of them
    /// precede the last batch.
    fn stream_bytes(batches: &[RecordBatch]) -> (Vec<u8>, usize) {
        let mut writer = StreamWriter::try_new(Vec::new(), &batches[0].schema()).unwrap();
        let mut before_last = 0;
        for batch in batches {
            before_last = writer.get_ref().len();
            writer.write(batch).unwrap();
        }
        writer.finish().unwrap();
        (writer.into_inner().unwrap(), before_last)
    }

    /// A stream cut short at a batch boundary is refused: it decodes to
    /// whole batches, and would lose the later ones without a word.
    #[test]
    fn test_decode_stream_refuses_a_stream_without_its_end() {
        let one = make_large_batch(3, 4);
        let two = make_large_batch(2, 5);
        let (stream, before_last) = stream_bytes(&[one, two]);

        let whole = decode_stream(Buffer::from_vec(stream.clone())).unwrap();
        assert_eq!(whole.len(), 2);

        let cut = Buffer::from_vec(stream[..before_last].to_vec());
        let err = decode_stream(cut).unwrap_err();
        assert!(err.contains("EOS"), "{err}");
    }

    /// A stream whose bodies are not aligned for their types is refused,
    /// not copied into aligned memory.
    #[test]
    fn test_decode_stream_refuses_a_misaligned_stream() {
        let (stream, _) = stream_bytes(&[make_large_batch(3, 4)]);
        let mut shifted = vec![0u8];
        shifted.extend_from_slice(&stream);
        let shifted = Buffer::from_vec(shifted).slice(1);
        assert_eq!(shifted.as_ptr() as usize % 2, 1);

        let err = decode_stream(shifted).unwrap_err();
        assert!(err.to_lowercase().contains("align"), "{err}");
    }

    /// A stream decodes to the batches written, in place: every buffer of
    /// a decoded column lies in the stream's own memory.
    #[test]
    fn test_decode_stream_round_trips_in_place() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, false),
            Field::new("s", DataType::Utf8, true),
        ]));
        let batch = |base: i64| {
            let columns: Vec<arrow::array::ArrayRef> = vec![
                Arc::new(Int64Array::from(vec![base, base + 1, i64::MAX])),
                Arc::new(StringArray::from(vec![Some("a"), None, Some("ccc")])),
            ];
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        };
        let written = [batch(1), batch(-7)];
        let (bytes, _) = stream_bytes(&written);
        let stream = Buffer::from_vec(bytes);
        let start = stream.as_ptr() as usize;
        let memory = start..start + stream.len();

        let decoded = decode_stream(stream.clone()).unwrap();
        assert_eq!(decoded, written);
        for batch in &decoded {
            for column in batch.columns() {
                let data = column.to_data();
                let buffers = data
                    .buffers()
                    .iter()
                    .chain(data.nulls().map(|n| n.buffer()));
                for buffer in buffers {
                    let at = buffer.as_ptr() as usize;
                    assert!(memory.contains(&at), "a buffer at {at:#x} is a copy");
                }
            }
        }
    }
}

#[cfg(all(test, not(target_os = "emscripten")))]
mod tests {
    use super::decode_tests::make_large_batch;
    use super::*;
    use crate::shm::SharedMemory;
    use crate::test_util::shm::{read_batches_from_shm, unique_shm_name, write_arrow_to_shm};
    use arrow::array::{Array, Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    #[test]
    fn test_write_batch_to_output_shm() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap();

        let shm_out = write_batch_to_output_shm(&batch, "test").unwrap();
        assert_eq!(shm_out.label, "test");
        assert!(shm_out.size > 0);
        assert!(shm_out.name.contains("gb-"));
        assert!(shm_out.name.ends_with("-test"));

        let batches = read_batches_from_shm(&shm_out.name, shm_out.size).unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);

        let id_col = batches[0]
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id_col.value(0), 1);
        assert_eq!(id_col.value(2), 3);

        let _ = SharedMemory::unlink(&shm_out.name);
    }

    /// A failed write unlinks the outputs written before it.
    #[test]
    fn test_shm_outputs_are_all_or_none() {
        let _registry = crate::shm::REGISTRY_TEST_LOCK.lock().unwrap();
        let batch = make_large_batch(3, 4);
        let mut outputs = ShmOutputs::default();
        outputs.write(&batch, "first").unwrap();
        let first = outputs.0[0].name.clone();
        assert!(SharedMemory::open_readonly(&first).is_ok());
        assert!(crate::shm::is_registered(&first));
        let err = outputs.write(&batch, "Not A Label").unwrap_err();
        assert!(err.contains("label"), "{err}");
        drop(outputs);
        assert!(SharedMemory::open_readonly(&first).is_err(), "{first} left");
        assert!(!crate::shm::is_registered(&first));

        // Handed over, they stay
        let mut outputs = ShmOutputs::default();
        outputs.write(&batch, "kept").unwrap();
        let kept = outputs.finish();
        assert!(SharedMemory::open_readonly(&kept[0].name).is_ok());
        let _ = SharedMemory::unlink(&kept[0].name);
    }

    #[test]
    fn test_read_batches_from_shm() {
        let name = unique_shm_name("aipc-read");
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec!["hello", "world"]))],
        )
        .unwrap();

        let holder = write_arrow_to_shm(&name, &batch);
        let size = holder.len();

        let result = read_batches_from_shm(&name, size).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].num_rows(), 2);

        let col = result[0]
            .column_by_name("x")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.value(0), "hello");
        assert_eq!(col.value(1), "world");

        let _ = SharedMemory::unlink(&name);
    }

    #[test]
    fn test_read_batches_nonexistent_shm() {
        let result = read_batches_from_shm("/nonexistent-shm-12345", 1024);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Failed to open shm"));
    }

    /// Regression test: passing a `size` larger than the actual data must
    /// surface as a decoder error, not a silent success. This is the exact
    /// failure mode the cross-platform `shm_input_size` plumbing was meant
    /// to fix on Darwin (where `fstat` over-reports the segment size). If
    /// a future change re-introduces an `fstat` fallback that produces a
    /// too-large size, this test catches it.
    #[test]
    fn test_read_with_oversize_errors() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec!["hello", "world"]))],
        )
        .unwrap();
        let shm_out = write_batch_to_output_shm(&batch, "oversize").unwrap();
        let inflated = shm_out.size + 1024;
        let result = read_batches_from_shm(&shm_out.name, inflated);
        assert!(
            result.is_err(),
            "Expected oversize read to error, got Ok with {} batches",
            result.as_ref().map(|v| v.len()).unwrap_or(0)
        );
        let err = result.unwrap_err();
        assert!(
            err.contains("Unexpected EOS") || err.contains("Failed to decode"),
            "Expected decoder EOS/decode error, got: {err}"
        );
        let _ = SharedMemory::unlink(&shm_out.name);
    }

    /// Passing `size == 0` against a non-empty segment must error explicitly,
    /// not silently return `Ok(Vec::new())`. Otherwise a caller that forgets
    /// to plumb `shm_input_size` would lose data with no diagnostic.
    #[test]
    fn test_read_with_size_zero_against_nonempty_errors() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Utf8, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["data"]))]).unwrap();
        let shm_out = write_batch_to_output_shm(&batch, "size-zero").unwrap();
        let result = read_batches_from_shm(&shm_out.name, 0);
        assert!(
            result.is_err(),
            "Expected size=0 against non-empty segment to error"
        );
        let err = result.unwrap_err();
        assert!(
            err.contains("size=0") && err.contains("non-empty"),
            "Expected explanatory error about size=0 vs non-empty, got: {err}"
        );
        let _ = SharedMemory::unlink(&shm_out.name);
    }

    // --- Zero-copy output and zero-copy input ---

    /// Read the on-disk size of a POSIX shm name (post-finish, not the
    /// 1 GiB virtual reservation). Equivalent to `fstat` on a freshly opened
    /// fd for the segment.
    fn fstat_shm_size(name: &str) -> usize {
        let c_name = CString::new(name).unwrap();
        unsafe {
            let fd = libc::shm_open(c_name.as_ptr(), libc::O_RDONLY, 0);
            assert!(fd >= 0, "shm_open failed for {name}");
            let mut st: libc::stat = std::mem::zeroed();
            let rc = libc::fstat(fd, &mut st);
            libc::close(fd);
            assert_eq!(rc, 0, "fstat failed for {name}");
            st.st_size as usize
        }
    }

    #[test]
    fn test_shm_writer_finish_leaves_segment_at_reservation() {
        // After finish(), the shm fd's reported size is the over-allocated
        // reservation, not the data length. macOS POSIX shm forbids a
        // second ftruncate, so the writer cannot legally shrink the
        // segment after sizing it once at create. The data length lives
        // in `ShmOutput::size`; readers must honor that, not `fstat`.
        // Sparse pages mean the actual RAM cost still tracks `written`,
        // not the reservation.
        let batch = make_large_batch(10, 4);
        let shm_out = write_batch_to_output_shm(&batch, "truncchk").unwrap();
        let on_disk = fstat_shm_size(&shm_out.name);
        let reservation = std::env::var("GPL_BOUNDARY_MAX_SHM_BYTES")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(DEFAULT_MAX_SHM_BYTES);
        assert_eq!(
            on_disk, reservation,
            "Segment fstat size {} should equal the reservation {} — \
             a regression that re-introduced ftruncate-down would make \
             it match shm_out.size {} instead",
            on_disk, reservation, shm_out.size
        );
        assert!(
            shm_out.size > 0 && shm_out.size < on_disk,
            "Data length {} should be much smaller than reservation {}",
            shm_out.size,
            on_disk
        );
        let _ = SharedMemory::unlink(&shm_out.name);
    }

    #[test]
    fn test_shm_writer_large_batch_roundtrip() {
        // 16 MB IPC payload — well above any small-buffer fast path — to
        // catch off-by-one or partial-write bugs in the new write path.
        let batch = make_large_batch(2048, 8000); // ~16 MB of string body
        let shm_out = write_batch_to_output_shm(&batch, "rt-large").unwrap();
        // Expect roughly 16.4 MB (2048 * 8000 bytes of body + IPC framing).
        assert!(
            shm_out.size > 16_000_000,
            "expected >16 MB written, got {}",
            shm_out.size
        );

        let batches = read_batches_from_shm(&shm_out.name, shm_out.size).unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 2048);

        let val_col = batches[0]
            .column_by_name("val")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(val_col.value(0).len(), 8000);
        assert_eq!(val_col.value(2047).len(), 8000);

        let _ = SharedMemory::unlink(&shm_out.name);
    }

    #[test]
    fn test_shm_writer_overflow_returns_error() {
        // Bound the writer at 8 KiB and try to write ~16 MiB. The Write
        // impl must return an error rather than silently truncating.
        let batch = make_large_batch(2048, 8000);
        let mut writer = ShmWriter::new_with_capacity("ovfl", 8 * 1024).unwrap();
        let written_name = writer.name.clone();
        let mut sw = StreamWriter::try_new(&mut writer, &batch.schema()).unwrap();
        let res = sw.write(&batch).and_then(|_| sw.finish());
        assert!(res.is_err(), "expected write error on capacity overflow");
        // `writer` Drop runs after `sw` Drop releases the borrow; verify
        // the shm got cleaned up automatically (no manual unlink).
        drop(sw);
        drop(writer);
        let still_there = SharedMemory::open_readonly(&written_name).is_ok();
        assert!(
            !still_there,
            "ShmWriter Drop on error path must unlink the shm; {written_name} still present"
        );
    }

    #[test]
    fn test_shm_writer_drop_unlinks_partial() {
        // Construct a writer, write a few bytes, drop without finish().
        // Drop must munmap, close, and shm_unlink so we don't leak.
        let writer = ShmWriter::new("partial").unwrap();
        let name = writer.name.clone();
        // Write something so a partial physical page is allocated.
        let mut writer = writer;
        writer.write_all(b"hello").unwrap();
        drop(writer);
        let still_there = SharedMemory::open_readonly(&name).is_ok();
        assert!(!still_there, "partial-write shm not cleaned: {name}");
    }

    #[test]
    fn test_input_values_buffer_points_into_mmap() {
        // True zero-copy proof, in two parts. The values buffer lies inside
        // the buffer `map_shm` returns, so `decode_stream` sliced it; and a
        // write to the segment through the writer's own mapping shows in
        // the column, so that buffer is the segment, not a copy of it.
        let n_rows = 1024;
        let str_len = 1024;
        let batch = make_large_batch(n_rows, str_len);
        let name = unique_shm_name("aipc-zc");
        let mut holder = write_arrow_to_shm(&name, &batch);

        let mapping = map_shm(&name, holder.len()).unwrap();
        let mmap_start = mapping.as_ptr() as usize;
        let mmap_end = mmap_start + mapping.len();
        let batches = decode_stream(mapping).unwrap();

        let val_col = batches[0]
            .column_by_name("val")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let values_ptr = val_col.values().as_ptr() as usize;
        let values_end = values_ptr + val_col.values().len();
        assert!(
            values_ptr >= mmap_start && values_end <= mmap_end,
            "Values buffer [{values_ptr:#x}, {values_end:#x}) is outside \
             mmap range [{mmap_start:#x}, {mmap_end:#x}) — read path is \
             copying instead of zero-slicing into the mmap"
        );
        assert_eq!(&val_col.value(0)[..1], "x");
        holder.as_mut_slice()[values_ptr - mmap_start] = b'y';
        assert_eq!(
            &val_col.value(0)[..1],
            "y",
            "a write to the segment does not show: map_shm copied it"
        );
    }

    #[test]
    fn test_input_mmap_outlives_unlink() {
        // Behavioral proof of zero-copy: shm_unlink only removes the name;
        // existing mmap regions stay valid until munmap. If the Arc owner
        // of the mmap is the returned Buffer, batches must remain readable
        // after the shm name is unlinked. A heap-copy implementation would
        // also pass this test, but combined with
        // `test_input_values_buffer_points_into_mmap` (which checks the
        // pointer is in the mmap range), passing both is true zero-copy
        // proof: addresses point at the mmap AND the mmap stays alive
        // through unlink.
        let n_rows = 256;
        let str_len = 512;
        let batch = make_large_batch(n_rows, str_len);
        let shm_out = write_batch_to_output_shm(&batch, "outlive").unwrap();

        let batches = read_batches_from_shm(&shm_out.name, shm_out.size).unwrap();

        SharedMemory::unlink(&shm_out.name).unwrap();
        assert!(SharedMemory::open_readonly(&shm_out.name).is_err());

        let val_col = batches[0]
            .column_by_name("val")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(val_col.len(), n_rows);
        assert_eq!(val_col.value(0).len(), str_len);
        assert_eq!(val_col.value(n_rows - 1).len(), str_len);
    }
}
