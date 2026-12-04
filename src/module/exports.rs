//! The module's exports: the C ABI a host calls. None of them unwinds;
//! `gb_call` answers a panic with an error reply.
//!
//! Memory passes between host and module in blocks `gb_alloc` makes: the
//! host writes a request and its payload into blocks, and reads a reply's
//! JSON where `gb_reply_json` points, until it frees the reply. A pointer
//! the module returns is an offset into its memory.
//!
//! The instance's one `Module` is held by one call at a time (`Instance`).
//! A call that finds it held, by a call still running on another thread or
//! by one a trap or an exception ended, gets an error reply: after either
//! the host must discard the instance.

use super::{Block, Module, Reply, ABI_VERSION};
use crate::batch::panic_message;
use std::cell::UnsafeCell;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};

/// The instance's `Module`, and whether a call holds it: a lock that is
/// never waited for. Not std's `Mutex`, which in a build without threads is
/// emscripten's pthread mutex, whose stubs there lock nothing.
struct Instance {
    held: AtomicBool,
    module: UnsafeCell<Module>,
}

// SAFETY: `module` is reached only through a `Hold`, and `held` lets one
// exist at a time; `Module` is `Send`, so the thread holding it may be any.
unsafe impl Sync for Instance where Module: Send {}

static INSTANCE: Instance = Instance {
    held: AtomicBool::new(false),
    module: UnsafeCell::new(Module::new()),
};

impl Instance {
    /// The module, if no call holds it.
    fn try_hold(&self) -> Option<Hold<'_>> {
        let held = self.held.swap(true, Ordering::Acquire);
        (!held).then_some(Hold(self))
    }
}

/// A call's hold on the instance's `Module`, until `release`. Not released
/// when dropped: a JavaScript exception thrown inside a call (emscripten's
/// `abort` throws one) unwinds through the call's frames, dropping what
/// they hold, and leaves the module mid-update.
struct Hold<'a>(&'a Instance);

impl Hold<'_> {
    fn module(&mut self) -> &mut Module {
        // SAFETY: this hold is the only one (`Instance::try_hold`).
        unsafe { &mut *self.0.module.get() }
    }

    fn release(self) {
        self.0.held.store(false, Ordering::Release);
    }
}

/// The ABI's version: what `init` reports as `abi_version`.
#[no_mangle]
pub extern "C" fn gb_abi_version() -> u32 {
    ABI_VERSION
}

/// A block of `len` bytes, aligned to 64, for a request or a payload; null
/// when `len` is 0 or memory cannot hold it.
#[no_mangle]
pub extern "C" fn gb_alloc(len: usize) -> *mut u8 {
    Block::alloc(len).map_or(ptr::null_mut(), Block::into_raw)
}

/// Free a block from `gb_alloc` that was not passed to `gb_call` as a
/// payload. A null `ptr`, or a `len` of 0, frees nothing.
///
/// # Safety
///
/// `ptr` is null, or a block `gb_alloc(len)` returned (with this `len`)
/// that has not been freed or passed to `gb_call` since.
#[no_mangle]
pub unsafe extern "C" fn gb_dealloc(ptr: *mut u8, len: usize) {
    // SAFETY: as the caller promises.
    drop(unsafe { Block::from_raw(ptr, len) });
}

/// Answer one request: `request_len` bytes of JSON at `request`, which the
/// caller still owns, and its payload, if it has one: a block from
/// `gb_alloc`, which is the module's from the call on (it is freed on every
/// path), or null and 0. Returns the reply, never null, for the caller to
/// free with `gb_reply_free`.
///
/// # Safety
///
/// `request` points to `request_len` readable bytes, or `request_len` is 0.
/// `payload` is null, or a block `gb_alloc(payload_len)` returned that has
/// not been freed or passed to `gb_call` since.
#[no_mangle]
pub unsafe extern "C" fn gb_call(
    request: *const u8,
    request_len: usize,
    payload: *mut u8,
    payload_len: usize,
) -> *mut Reply {
    // Taken first, so that every path below frees it.
    // SAFETY: as the caller promises.
    let block = unsafe { Block::from_raw(payload, payload_len) };
    let reply = if request.is_null() && request_len > 0 {
        Reply::error(&format!("request: null with a length of {request_len}"))
    } else if payload.is_null() && payload_len > 0 {
        Reply::error(&format!("payload: null with a length of {payload_len}"))
    } else if !payload.is_null() && payload_len == 0 {
        // `gb_alloc` makes no block of 0 bytes.
        Reply::error("payload: a pointer with a length of 0")
    } else if let Some(mut hold) = INSTANCE.try_hold() {
        let request = match request_len {
            0 => &[][..],
            // SAFETY: as the caller promises.
            _ => unsafe { std::slice::from_raw_parts(request, request_len) },
        };
        let call = || hold.module().call(request, block);
        let reply = catch_unwind(AssertUnwindSafe(call)).unwrap_or_else(|panic| {
            let why = format!("gpl-boundary panicked: {}", panic_message(&*panic));
            // The panic may have left the module, or a tool's state,
            // inconsistent.
            hold.module().die(&why);
            Reply::dead(&why)
        });
        // Only here: a trap or an exception that ends the call leaves the
        // module held.
        hold.release();
        reply
    } else {
        Reply::error(
            "the instance is in another call, or one that a trap or an exception ended: \
             discard this instance",
        )
    };
    Box::into_raw(Box::new(reply))
}

/// The reply's JSON, `gb_reply_json_len(reply)` bytes of UTF-8, valid
/// until `gb_reply_free(reply)`; null for a null `reply`.
///
/// # Safety
///
/// `reply` is null, or a reply `gb_call` returned that has not been freed.
#[no_mangle]
pub unsafe extern "C" fn gb_reply_json(reply: *const Reply) -> *const u8 {
    // SAFETY: as the caller promises.
    unsafe { reply.as_ref() }.map_or(ptr::null(), |reply| reply.json().as_ptr())
}

/// The length of the reply's JSON; 0 for a null `reply`.
///
/// # Safety
///
/// As `gb_reply_json`.
#[no_mangle]
pub unsafe extern "C" fn gb_reply_json_len(reply: *const Reply) -> usize {
    // SAFETY: as the caller promises.
    unsafe { reply.as_ref() }.map_or(0, |reply| reply.json().len())
}

/// Free a reply, and the memory its JSON is in; a null `reply` frees
/// nothing.
///
/// # Safety
///
/// `reply` is null, or a reply `gb_call` returned that has not been freed.
#[no_mangle]
pub unsafe extern "C" fn gb_reply_free(reply: *mut Reply) {
    if !reply.is_null() {
        // SAFETY: as the caller promises: `gb_call` made it with `Box`.
        drop(unsafe { Box::from_raw(reply) });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::module::memory::live;
    use crate::module::memory::BLOCK_ALIGN;
    use serde_json::Value;

    /// A reply's JSON, read through the exports; the reply is freed.
    fn take(reply: *mut Reply) -> Value {
        assert!(!reply.is_null());
        // SAFETY: `reply` is one `gb_call` returned, freed only here.
        unsafe {
            let json = std::slice::from_raw_parts(gb_reply_json(reply), gb_reply_json_len(reply));
            let json = serde_json::from_slice(json).unwrap();
            gb_reply_free(reply);
            json
        }
    }

    /// `gb_call` on `request` and the payload block `payload` of
    /// `payload_len` bytes (null and 0 for none).
    fn call(request: &[u8], payload: *mut u8, payload_len: usize) -> Value {
        // SAFETY: `request` is a live slice; the tests pass a payload as
        // `gb_call` requires, or a null one, which it does not read.
        take(unsafe { gb_call(request.as_ptr(), request.len(), payload, payload_len) })
    }

    /// A streaming context whose every batch succeeds, with nothing, and
    /// whose drop panics.
    struct PanicsOnDrop;

    impl crate::tools::StreamingContext for PanicsOnDrop {
        fn run_batch(
            &mut self,
            _input: Vec<arrow::record_batch::RecordBatch>,
        ) -> Result<crate::tools::ToolOutput, String> {
            Ok(crate::tools::ToolOutput {
                outputs: vec![],
                result: serde_json::json!({}),
            })
        }
    }

    impl Drop for PanicsOnDrop {
        fn drop(&mut self) {
            panic!("the context's drop panics");
        }
    }

    /// The exports, in the one test that uses the instance's `Module`
    /// (another running at the same time would find it held).
    #[test]
    fn test_the_exports() {
        assert_eq!(gb_abi_version(), ABI_VERSION);

        let block = gb_alloc(100);
        assert!(!block.is_null());
        assert_eq!(block as usize % BLOCK_ALIGN, 0);
        // SAFETY: the block just made, with its length.
        unsafe { gb_dealloc(block, 100) };
        assert!(gb_alloc(0).is_null());
        assert!(gb_alloc(usize::MAX).is_null());
        // SAFETY: null frees nothing.
        unsafe { gb_dealloc(ptr::null_mut(), 0) };

        let init = br#"{"init":{}}"#;
        let reply = call(init, ptr::null_mut(), 0);
        assert_eq!(reply["success"], true, "{reply}");
        assert_eq!(reply["abi_version"], ABI_VERSION);

        // The payload is the module's from the call on: refused, and freed;
        // or given to a batch's input, and freed.
        let reply = call(init, gb_alloc(8), 8);
        assert_eq!(reply["error"], "init takes no payload (got 8 bytes)");
        let batch = br#"{"batch":{"tool":"no-such","batch_id":3}}"#;
        let reply = call(batch, gb_alloc(8), 8);
        assert_eq!(reply["error"], "Unknown tool: no-such");
        assert_eq!(reply["batch_id"], 3);
        assert_eq!(live::blocks(), 0);

        let reply = call(
            br#"{"fingerprint":{"tool":"t","config":{}}}"#,
            ptr::null_mut(),
            0,
        );
        assert_eq!(reply["fingerprint"], r#"["t",{}]"#);
        let reply = call(br#"{"close":{}}"#, ptr::null_mut(), 0);
        assert_eq!(reply["success"], true);

        // A null pointer with a length, from either side, or a pointer with a
        // length of 0, is refused; a payload with it is freed.
        // SAFETY: the null request is not read; the payload is a block.
        let reply = take(unsafe { gb_call(ptr::null(), 4, gb_alloc(8), 8) });
        assert_eq!(reply["error"], "request: null with a length of 4");
        let reply = call(init, ptr::null_mut(), 4);
        assert_eq!(reply["error"], "payload: null with a length of 4");
        let unsized_payload = gb_alloc(8);
        let reply = call(init, unsized_payload, 0);
        assert_eq!(reply["error"], "payload: a pointer with a length of 0");
        // SAFETY: the block `gb_call` refused, which is still the caller's.
        unsafe { gb_dealloc(unsized_payload, 8) };
        assert_eq!(live::blocks(), 0);

        // A module another call holds: an error reply, not a wait, and the
        // payload freed; answered again once released.
        let hold = INSTANCE.try_hold().unwrap();
        let reply = call(init, gb_alloc(8), 8);
        assert_eq!(reply["success"], false);
        let error = reply["error"].as_str().unwrap();
        assert!(error.contains("discard this instance"), "{error}");
        assert_eq!(live::blocks(), 0);
        hold.release();
        assert_eq!(call(init, ptr::null_mut(), 0)["success"], true);

        // A hold dropped, not released (what an exception unwinding through
        // a call does), leaves the module held.
        let unreleased = INSTANCE.try_hold().unwrap();
        let _ = unreleased;
        let reply = call(init, ptr::null_mut(), 0);
        assert!(reply["error"]
            .as_str()
            .unwrap()
            .contains("discard this instance"));
        INSTANCE.held.store(false, Ordering::Release);

        // A panic outside a batch's guard is answered, the module is
        // released, and the instance is dead: here a context's drop, on
        // close.
        {
            let mut hold = INSTANCE.try_hold().unwrap();
            hold.module().open = Some(Box::new(|_, _| {
                Ok((crate::tools::Runner::Streaming(Box::new(PanicsOnDrop)), 1))
            }));
            hold.release();
        }
        let reply = call(br#"{"batch":{"tool":"t"}}"#, ptr::null_mut(), 0);
        assert_eq!(reply["success"], true, "{reply}");
        let reply = call(br#"{"close":{}}"#, ptr::null_mut(), 0);
        assert_eq!(
            reply,
            serde_json::json!({
                "success": false,
                "error": "gpl-boundary panicked: the context's drop panics",
                "dead": true,
            })
        );
        assert_eq!(
            call(br#"{"close":{}}"#, ptr::null_mut(), 0)["success"],
            true
        );
        let reply = call(br#"{"batch":{"tool":"t"}}"#, ptr::null_mut(), 0);
        let dead = "this instance is dead (gpl-boundary panicked: the context's drop panics): \
                    discard it";
        assert_eq!(
            reply,
            serde_json::json!({"success": false, "error": dead, "dead": true})
        );
        {
            let mut hold = INSTANCE.try_hold().unwrap();
            hold.module().open = None;
            hold.module().dead = None;
            hold.release();
        }

        // A null reply reads as nothing, and frees nothing.
        // SAFETY: null.
        unsafe {
            assert!(gb_reply_json(ptr::null()).is_null());
            assert_eq!(gb_reply_json_len(ptr::null()), 0);
            gb_reply_free(ptr::null_mut());
        }
    }
}
