//! Module memory the host and the module pass between them: blocks
//! (`Block`), which carry requests and payloads in, and the outputs a batch
//! writes (`Outputs`), which its reply carries out.

use crate::arrow_ipc::encode_stream;
use crate::batch::OutputSink;
use arrow::buffer::Buffer;
use arrow::record_batch::RecordBatch;
use std::alloc::{self, Layout};
use std::io::{self, Write};
use std::mem::ManuallyDrop;
use std::ptr::NonNull;
use std::sync::Arc;

/// The alignment of every block `gb_alloc` makes: Arrow's, so a payload's
/// buffers can be read where they lie.
pub const BLOCK_ALIGN: usize = 64;

/// A block of module memory, of at least one byte, aligned to
/// `BLOCK_ALIGN`, and zeroed when made, so that every byte of it is
/// initialized whatever the host writes; freed when dropped.
pub struct Block {
    ptr: NonNull<u8>,
    len: usize,
}

// SAFETY: a block is its owner's alone, as a `Box<[u8]>` is, and once an
// Arrow buffer owns it (`into_buffer`) it is only read.
unsafe impl Send for Block {}
unsafe impl Sync for Block {}

impl Block {
    /// A new block of `len` bytes; `None` when `len` is 0 or memory cannot
    /// hold it.
    pub fn alloc(len: usize) -> Option<Self> {
        let layout = Layout::from_size_align(len, BLOCK_ALIGN).ok()?;
        if len == 0 {
            return None;
        }
        // SAFETY: the layout's size is not zero.
        let ptr = NonNull::new(unsafe { alloc::alloc_zeroed(layout) })?;
        #[cfg(test)]
        live::add(1);
        Some(Self { ptr, len })
    }

    /// Take back a block `into_raw` gave out. `None`, taking nothing, for a
    /// null `ptr` or a `len` of 0.
    ///
    /// # Safety
    ///
    /// `ptr` is null, or `len` is 0, or `ptr` came from `into_raw` on a
    /// block of `len` bytes and has not been taken back since.
    pub unsafe fn from_raw(ptr: *mut u8, len: usize) -> Option<Self> {
        if len == 0 {
            return None;
        }
        NonNull::new(ptr).map(|ptr| Self { ptr, len })
    }

    /// The block's address; the block is the caller's to take back with
    /// `from_raw`.
    pub fn into_raw(self) -> *mut u8 {
        ManuallyDrop::new(self).ptr.as_ptr()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    /// The block as an Arrow buffer, which owns it: the block is freed when
    /// the buffer, and every array sliced from it, has been dropped.
    pub fn into_buffer(self) -> Buffer {
        let (ptr, len) = (self.ptr, self.len);
        // SAFETY: the block is `len` initialized bytes at `ptr` (`alloc`
        // zeroed them), and the buffer owns the block, so they live as long
        // as it does.
        unsafe { Buffer::from_custom_allocation(ptr, len, Arc::new(self)) }
    }

    #[cfg(test)]
    pub fn addr(&self) -> usize {
        self.ptr.as_ptr() as usize
    }

    #[cfg(test)]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: the block is `len` bytes at `ptr`, this block's alone.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
    }
}

impl Drop for Block {
    fn drop(&mut self) {
        #[cfg(test)]
        live::add(-1);
        // SAFETY: `alloc` made the block with this layout, which it checked.
        unsafe {
            let layout = Layout::from_size_align_unchecked(self.len, BLOCK_ALIGN);
            alloc::dealloc(self.ptr.as_ptr(), layout);
        }
    }
}

/// The blocks alive on this thread, in a test build, so that a test can
/// check that a call freed its payload. Natively each test runs on a thread
/// of its own; under node the tests run one after another on one thread,
/// so a block one test leaks fails the later tests' checks too.
#[cfg(test)]
pub mod live {
    use std::cell::Cell;

    thread_local!(static BLOCKS: Cell<isize> = const { Cell::new(0) });

    pub(super) fn add(n: isize) {
        BLOCKS.with(|blocks| blocks.set(blocks.get() + n));
    }

    pub fn blocks() -> isize {
        BLOCKS.with(Cell::get)
    }
}

/// One output a batch wrote: its label, and its Arrow IPC stream.
pub struct Output {
    pub label: String,
    pub stream: Vec<u8>,
}

/// A batch's outputs, encoded into module memory for its reply. The
/// module's copy of each encoded output is reserved fallibly, so an output
/// memory cannot hold that copy of, or one longer than `cap` bytes, fails
/// the batch rather than the module. Arrow's encoder builds each batch's
/// body in a buffer of its own first, which is not reserved fallibly: an
/// output too large to encode at all still traps. `cap` is for the tests;
/// the module's is `usize::MAX`.
pub struct Outputs {
    written: Vec<Output>,
    cap: usize,
}

impl Outputs {
    pub fn new(cap: usize) -> Self {
        Self {
            written: Vec::new(),
            cap,
        }
    }
}

impl OutputSink for Outputs {
    type Written = Vec<Output>;

    fn write(&mut self, batch: &RecordBatch, label: &str) -> Result<(), String> {
        let encoded = encode_stream(Fallible::new(self.cap), batch);
        let stream = encoded.map_err(|e| format!("output {label}: {e}"))?.bytes;
        self.written.push(Output {
            label: label.to_string(),
            stream,
        });
        Ok(())
    }

    fn finish(self) -> Vec<Output> {
        self.written
    }
}

/// A writer into memory that it reserves fallibly, of at most `cap` bytes:
/// a write past either is an error.
struct Fallible {
    bytes: Vec<u8>,
    cap: usize,
}

impl Fallible {
    fn new(cap: usize) -> Self {
        Self {
            bytes: Vec::new(),
            cap,
        }
    }
}

impl Write for Fallible {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > self.cap - self.bytes.len() {
            let why = format!("an output longer than {} bytes", self.cap);
            return Err(io::Error::new(io::ErrorKind::OutOfMemory, why));
        }
        (self.bytes.try_reserve(buf.len())).map_err(|e| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                format!("module memory is full: {e}"),
            )
        })?;
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow_ipc::decode_stream;
    use crate::module::tests::numbers;

    #[test]
    fn test_blocks_are_aligned_and_none_when_memory_cannot_hold_them() {
        for len in [1, 7, 63, 64, 65, 4096, 1 << 20] {
            let block = Block::alloc(len).unwrap();
            assert_eq!(block.len(), len);
            let ptr = block.into_raw();
            assert_eq!(ptr as usize % BLOCK_ALIGN, 0, "{len} bytes at {ptr:p}");
            // SAFETY: `ptr` is the block of `len` bytes just given out.
            drop(unsafe { Block::from_raw(ptr, len) });
        }
        assert!(Block::alloc(0).is_none());
        // Larger than any layout (rounded up to the alignment, past isize::MAX).
        assert!(Block::alloc(usize::MAX).is_none());
        // A valid layout no allocator can give: on wasm32 the whole of
        // memory's 2 GB maximum.
        assert!(Block::alloc(isize::MAX as usize & !(BLOCK_ALIGN - 1)).is_none());
        assert_eq!(live::blocks(), 0);
    }

    /// A block given to an Arrow buffer is freed when the buffer and the
    /// arrays read from it are.
    #[test]
    fn test_a_block_lives_as_long_as_the_arrays_read_from_it() {
        let stream = encode_stream(Vec::new(), &numbers(3)).unwrap();
        let mut block = Block::alloc(stream.len()).unwrap();
        block.as_mut_slice().copy_from_slice(&stream);
        let decoded = decode_stream(block.into_buffer()).unwrap();
        assert_eq!(live::blocks(), 1);
        let column = decoded[0].column(0).clone();
        drop(decoded);
        assert_eq!(live::blocks(), 1);
        assert_eq!(column.len(), 3);
        drop(column);
        assert_eq!(live::blocks(), 0);
    }

    #[test]
    fn test_an_output_longer_than_the_cap_is_an_error() {
        let batch = numbers(100);
        let mut outputs = Outputs::new(64);
        let error = outputs.write(&batch, "big").unwrap_err();
        assert!(error.starts_with("output big: "), "{error}");
        assert!(error.contains("an output longer than 64 bytes"), "{error}");
        let mut outputs = Outputs::new(usize::MAX);
        outputs.write(&batch, "big").unwrap();
        let written = outputs.finish();
        assert_eq!(written[0].label, "big");
        let decoded = decode_stream(Buffer::from_vec(written[0].stream.clone())).unwrap();
        assert_eq!(decoded, vec![batch]);
    }

    /// An output memory cannot hold a copy of is an error, not a trap. On
    /// wasm32 memory's maximum is 2 GB: 1.2 GB written, its copy cannot be
    /// reserved.
    #[cfg(target_os = "emscripten")]
    #[test]
    fn test_an_output_memory_cannot_hold_is_an_error() {
        let bytes = vec![0u8; 1_200_000_000];
        let error = Fallible::new(usize::MAX).write(&bytes).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::OutOfMemory);
        assert!(
            error.to_string().contains("module memory is full"),
            "{error}"
        );
    }
}
