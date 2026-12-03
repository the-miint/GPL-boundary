//! The WebAssembly module's front end. A host (JavaScript) calls the
//! module's exports (`exports`): it writes a request, a JSON object whose
//! one key names its kind, into module memory, calls `gb_call`, and reads
//! the reply's JSON there. `Module` is one instance's state and answers the
//! requests.
//!
//! Built for emscripten, and natively for the tests, so the native test
//! suite and clippy cover it too.
//!
//! The request kinds:
//! - `{"init":{}}`: the ABI's version, gpl-boundary's version and the
//!   module's tools, each with its `schema_version`;
//! - `{"describe":{"tool":"<name>"}}`: the tool's description, as
//!   `--describe` prints it natively.
//!
//! Every reply has `success`; a failed request's reply has `error`, and
//! nothing else.

pub mod exports;

use crate::tools::{describe_tool, registered_tools_with_versions};
use serde::Deserialize;
use serde_json::{json, Value};
use std::alloc::{self, Layout};
use std::mem::ManuallyDrop;
use std::ptr::NonNull;

/// The ABI's version, which `init` and `gb_abi_version` report. Bumped on
/// any change to an export's signature or meaning, to a request kind, or to
/// a reply field (one added, renamed, removed or given another type), in
/// the commit that makes it.
pub const ABI_VERSION: u32 = 1;

/// The alignment of every block `gb_alloc` makes: Arrow's, so a payload's
/// buffers can be read where they lie.
pub const BLOCK_ALIGN: usize = 64;

/// One request: an object whose one key names its kind.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Init(Init),
    Describe(Describe),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Init {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Describe {
    tool: String,
}

/// One module instance's state.
pub struct Module {}

impl Module {
    pub const fn new() -> Self {
        Self {}
    }

    /// Answer one request. The call takes `payload`, the request's payload
    /// if it has one, and frees it before it returns.
    pub fn call(&mut self, request: &[u8], payload: Option<Block>) -> Reply {
        match self.answer(request, payload) {
            Ok(reply) => Reply::new(&reply),
            Err(error) => Reply::error(&error),
        }
    }

    fn answer(&mut self, request: &[u8], payload: Option<Block>) -> Result<Value, String> {
        let request: Request =
            serde_json::from_slice(request).map_err(|e| format!("request: {e}"))?;
        match request {
            Request::Init(Init {}) => {
                takes_no_payload("init", payload)?;
                Ok(json!({
                    "success": true,
                    "abi_version": ABI_VERSION,
                    "gpl_boundary_version": env!("CARGO_PKG_VERSION"),
                    "tools": registered_tools_with_versions(),
                }))
            }
            Request::Describe(Describe { tool }) => {
                takes_no_payload("describe", payload)?;
                let description =
                    describe_tool(&tool).ok_or_else(|| format!("Unknown tool: {tool}"))?;
                Ok(json!({"success": true, "description": description}))
            }
        }
    }
}

/// Refuse a payload on a request of a kind that takes none.
fn takes_no_payload(kind: &str, payload: Option<Block>) -> Result<(), String> {
    match payload {
        None => Ok(()),
        Some(block) => Err(format!(
            "{kind} takes no payload (got {} bytes)",
            block.len()
        )),
    }
}

/// A reply: its JSON, in module memory, where the host reads it until it
/// frees the reply.
pub struct Reply {
    json: Vec<u8>,
}

impl Reply {
    fn new(value: &Value) -> Self {
        Self {
            json: value.to_string().into_bytes(),
        }
    }

    /// A failed request's reply.
    pub fn error(message: &str) -> Self {
        Self::new(&json!({"success": false, "error": message}))
    }

    /// The reply's JSON, UTF-8.
    pub fn json(&self) -> &[u8] {
        &self.json
    }
}

/// A block of module memory, of at least one byte, aligned to
/// `BLOCK_ALIGN`; freed when dropped.
pub struct Block {
    ptr: NonNull<u8>,
    len: usize,
}

impl Block {
    /// A new block of `len` bytes; `None` when `len` is 0 or memory cannot
    /// hold it.
    pub fn alloc(len: usize) -> Option<Self> {
        let layout = Layout::from_size_align(len, BLOCK_ALIGN).ok()?;
        if len == 0 {
            return None;
        }
        // SAFETY: the layout's size is not zero.
        let ptr = NonNull::new(unsafe { alloc::alloc(layout) })?;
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
}

impl Drop for Block {
    fn drop(&mut self) {
        // SAFETY: `alloc` made the block with this layout, which it checked.
        unsafe {
            let layout = Layout::from_size_align_unchecked(self.len, BLOCK_ALIGN);
            alloc::dealloc(self.ptr.as_ptr(), layout);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::list_tools;

    /// The reply to `request`, with no payload, as JSON.
    fn ask(module: &mut Module, request: Value) -> Value {
        let reply = module.call(request.to_string().as_bytes(), None);
        serde_json::from_slice(reply.json()).unwrap()
    }

    /// The ABI's version. A change to an export's signature or meaning, to
    /// a request kind, or to a reply field bumps `ABI_VERSION`, and this
    /// value with it, in the same commit.
    #[test]
    fn test_abi_version_landmark() {
        assert_eq!(ABI_VERSION, 1);
    }

    #[test]
    fn test_init_reports_the_abi_and_the_tools() {
        let reply = ask(&mut Module::new(), json!({"init": {}}));
        let tools = serde_json::to_value(registered_tools_with_versions()).unwrap();
        assert!(!tools.as_array().unwrap().is_empty());
        assert_eq!(
            reply,
            json!({
                "success": true,
                "abi_version": ABI_VERSION,
                "gpl_boundary_version": env!("CARGO_PKG_VERSION"),
                "tools": tools,
            })
        );
    }

    #[test]
    fn test_describe_is_the_tools_description() {
        let mut module = Module::new();
        for name in list_tools() {
            let reply = ask(&mut module, json!({"describe": {"tool": name}}));
            let description = serde_json::to_value(describe_tool(&name).unwrap()).unwrap();
            assert_eq!(reply, json!({"success": true, "description": description}));
        }
    }

    #[test]
    fn test_describe_refuses_an_unknown_tool() {
        let reply = ask(&mut Module::new(), json!({"describe": {"tool": "no-such"}}));
        assert_eq!(
            reply,
            json!({"success": false, "error": "Unknown tool: no-such"})
        );
    }

    /// A payload on a kind that takes none is refused, naming the kind.
    #[test]
    fn test_init_and_describe_take_no_payload() {
        let mut module = Module::new();
        for (kind, request) in [
            ("init", json!({"init": {}})),
            ("describe", json!({"describe": {"tool": "no-such"}})),
        ] {
            let reply = module.call(request.to_string().as_bytes(), Block::alloc(3));
            let reply: Value = serde_json::from_slice(reply.json()).unwrap();
            assert_eq!(
                reply,
                json!({"success": false, "error": format!("{kind} takes no payload (got 3 bytes)")})
            );
        }
    }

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
    }
}
