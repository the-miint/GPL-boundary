//! The WebAssembly module's front end. A host (JavaScript) calls the
//! module's exports (`exports`): it writes a request, a JSON object whose
//! one key names its kind, into module memory, with a payload if the kind
//! takes one, calls `gb_call`, and reads the reply there. `Module` is one
//! instance's state and answers the requests. `wasm/ABI.md` specifies the
//! ABI: the exports, the request kinds and their replies, and failures.
//!
//! Built for emscripten, and natively for the tests, so the native test
//! suite and clippy cover it too.

mod memory;
#[cfg(test)]
mod parity;

pub mod exports;

use crate::batch::{self, panic_message, Guarded};
use crate::fingerprint::Fingerprint;
use crate::tools::{
    self, describe_tool, registered_tools_with_versions, tool_threads, unknown_tool, Runner,
};
use arrow::buffer::Buffer;
pub use memory::Block;
use memory::{Output, Outputs};
use serde::Deserialize;
use serde_json::{json, Value};
use std::panic::{catch_unwind, AssertUnwindSafe};

/// The ABI's version, which `init` and `gb_abi_version` report; when it is
/// bumped: `wasm/ABI.md`, "Versions".
pub const ABI_VERSION: u32 = 2;

/// One request: an object whose one key names its kind.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Request {
    Init(InitArgs),
    Describe(DescribeArgs),
    Fingerprint(FingerprintArgs),
    Batch(BatchArgs),
    Close(CloseArgs),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InitArgs {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DescribeArgs {
    tool: String,
}

/// A batch's tool and config, as native batch requests carry them: a
/// missing config is null.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FingerprintArgs {
    tool: String,
    #[serde(default)]
    config: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchArgs {
    tool: String,
    #[serde(default)]
    config: Value,
    #[serde(default)]
    batch_id: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CloseArgs {}

/// How a batch's runner is made: the tool's streaming context, or the tool
/// itself, and its `schema_version`; an error names an unknown tool or a
/// context that cannot be made.
type Open = dyn FnMut(&str, &Value) -> Result<(Runner, u32), String> + Send;

/// The fingerprint an instance serves, and its runner.
struct Bound {
    fingerprint: Fingerprint,
    runner: Guarded,
    schema_version: u32,
}

/// One module instance's state.
pub struct Module {
    bound: Option<Bound>,
    /// Set when a panic has left the bound runner without its streaming
    /// context, or reached `gb_call`'s catch, outside a batch's guard
    /// (`die`): the refusal every later batch gets. `close` does not clear it, since the panic may have
    /// left the tool's C library state inconsistent: the host discards the
    /// instance.
    dead: Option<String>,
    /// How a batch's runner is made: `None` for the registered tools'
    /// (`tools::open`); a test gives its own.
    open: Option<Box<Open>>,
    /// The longest output a batch may write, in bytes: no limit but
    /// memory's, except in a test.
    output_cap: usize,
}

impl Module {
    pub const fn new() -> Self {
        Self {
            bound: None,
            dead: None,
            open: None,
            output_cap: usize::MAX,
        }
    }

    /// Answer one request. The call takes `payload`, the request's payload
    /// if it has one, and frees it, or gives it to the batch's input, which
    /// is freed by the time the call returns.
    pub fn call(&mut self, request: &[u8], payload: Option<Block>) -> Reply {
        let request = match serde_json::from_slice::<Request>(request) {
            Ok(request) => request,
            Err(e) => return Reply::error(&format!("request: {e}")),
        };
        let answer = match request {
            Request::Init(InitArgs {}) => takes_no_payload("init", payload).map(|()| {
                json!({
                    "success": true,
                    "abi_version": ABI_VERSION,
                    "gpl_boundary_version": env!("CARGO_PKG_VERSION"),
                    "tools": registered_tools_with_versions(),
                })
            }),
            Request::Describe(DescribeArgs { tool }) => takes_no_payload("describe", payload)
                .and_then(|()| {
                    let description = describe_tool(&tool).ok_or_else(|| unknown_tool(&tool))?;
                    Ok(json!({"success": true, "description": description}))
                }),
            Request::Fingerprint(FingerprintArgs { tool, config }) => {
                takes_no_payload("fingerprint", payload).map(|()| {
                    let fingerprint = Fingerprint::new(&tool, &config).json();
                    let threads = tool_threads(&tool, &config);
                    json!({"success": true, "fingerprint": fingerprint, "threads": threads})
                })
            }
            Request::Close(CloseArgs {}) => takes_no_payload("close", payload).map(|()| {
                // Unbound before the runner drops: a panic dropping it
                // leaves the instance serving none.
                drop(self.bound.take());
                json!({"success": true})
            }),
            Request::Batch(args) => return self.batch(args, payload),
        };
        match answer {
            Ok(reply) => Reply::new(reply),
            Err(error) => Reply::error(&error),
        }
    }

    /// Run one batch: bind the instance to its fingerprint (opening the
    /// runner) or check that it is bound to it, and run the runner on the
    /// payload. The reply carries the `batch_id`, and `dead` once a panic
    /// has left the instance dead (`die`), after which every batch is
    /// refused.
    fn batch(&mut self, args: BatchArgs, payload: Option<Block>) -> Reply {
        let BatchArgs {
            tool,
            config,
            batch_id,
        } = args;
        let input = payload.map_or_else(|| Buffer::from_vec(Vec::<u8>::new()), Block::into_buffer);
        let cap = self.output_cap;
        let fingerprint = Fingerprint::new(&tool, &config);
        let bound = match &self.dead {
            Some(error) => Err(error.clone()),
            None => self.bind(fingerprint, &tool, &config),
        };
        let (mut reply, outputs) = match bound {
            Err(error) => (refusal(&error), None),
            Ok(bound) => {
                let handled = bound.runner.handle(|runner| {
                    batch::run(input, Outputs::new(cap), |batches| {
                        runner.run(&config, batches)
                    })
                });
                match handled.and_then(|run| run) {
                    Ok((result, outputs)) => {
                        let reply = json!({
                            "success": true,
                            "schema_version": bound.schema_version,
                            "result": result,
                        });
                        (reply, Some(outputs))
                    }
                    Err(error) => (refusal(&error), None),
                }
            }
        };
        if let Some(batch_id) = batch_id {
            reply["batch_id"] = batch_id.into();
        }
        if let Some(bound) = self.bound.as_ref().filter(|b| b.runner.is_dead()) {
            let why = format!("a batch of tool '{}' panicked", bound.fingerprint.tool);
            self.die(&why);
        }
        if self.dead.is_some() {
            reply["dead"] = true.into();
        }
        match outputs {
            Some(outputs) => Reply::with_outputs(reply, outputs),
            None => Reply::new(reply),
        }
    }

    /// Leave the instance dead, after a panic (`why`) that may have left
    /// its state inconsistent: every later batch is refused, and the host
    /// discards the instance. The first panic is the one a refusal names.
    pub fn die(&mut self, why: &str) {
        (self.dead).get_or_insert_with(|| format!("this instance is dead ({why}): discard it"));
    }

    /// The instance's runner for `fingerprint`: the one it is bound to, or,
    /// if it is bound to none, one opened for `tool` and `config`, which
    /// binds it. An instance bound to another fingerprint refuses, and a
    /// runner that does not open binds nothing.
    fn bind(
        &mut self,
        fingerprint: Fingerprint,
        tool: &str,
        config: &Value,
    ) -> Result<&mut Bound, String> {
        let bound = match self.bound.take() {
            Some(bound) if bound.fingerprint == fingerprint => bound,
            Some(bound) => {
                let error = format!(
                    "this instance serves {}, not {}: close it to serve another",
                    bound.fingerprint.json(),
                    fingerprint.json()
                );
                self.bound = Some(bound);
                return Err(error);
            }
            None => {
                let open = || match &mut self.open {
                    Some(open) => open(tool, config),
                    None => tools::open(tool, config),
                };
                let opened = catch_unwind(AssertUnwindSafe(open)).map_err(|panic| {
                    let why = panic_message(&*panic);
                    format!("Tool '{tool}' panicked opening its runner: {why}")
                })?;
                let (runner, schema_version) = opened?;
                Bound {
                    fingerprint,
                    runner: Guarded::new(runner, tool),
                    schema_version,
                }
            }
        };
        Ok(self.bound.insert(bound))
    }
}

/// A refused request's reply.
fn refusal(error: &str) -> Value {
    json!({"success": false, "error": error})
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

/// A reply: its JSON and a batch's outputs, in module memory, where the
/// host reads them until it frees the reply. A batch's reply lists each
/// output's `label`, and the address (`ptr`) and length (`size`) of its
/// Arrow IPC stream.
pub struct Reply {
    json: Vec<u8>,
    /// Held, not read: the JSON points into it.
    #[cfg_attr(not(test), allow(dead_code))]
    outputs: Vec<Output>,
}

impl Reply {
    fn new(value: Value) -> Self {
        Self {
            json: value.to_string().into_bytes(),
            outputs: Vec::new(),
        }
    }

    /// A batch's reply: `value`, listing `outputs`, which the reply keeps.
    fn with_outputs(mut value: Value, outputs: Vec<Output>) -> Self {
        let listed: Vec<Value> = (outputs.iter())
            .map(|output| {
                json!({
                    "label": output.label,
                    "ptr": output.stream.as_ptr() as usize,
                    "size": output.stream.len(),
                })
            })
            .collect();
        value["outputs"] = listed.into();
        Self {
            json: value.to_string().into_bytes(),
            outputs,
        }
    }

    /// A failed request's reply.
    pub fn error(message: &str) -> Self {
        Self::new(refusal(message))
    }

    /// The reply to a request that a panic failed and left the instance
    /// dead (`Module::die`).
    pub fn dead(message: &str) -> Self {
        let mut reply = refusal(message);
        reply["dead"] = true.into();
        Self::new(reply)
    }

    /// The reply's JSON, UTF-8.
    pub fn json(&self) -> &[u8] {
        &self.json
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow_ipc::{decode_stream, encode_stream};
    use crate::test_util::{numbers, PanickingContext, PanicsOnRequest};
    use crate::tools::{list_tools, StreamingContext, ToolOutput};
    use arrow::record_batch::RecordBatch;
    use memory::live;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    /// The reply's JSON.
    fn json_of(reply: &Reply) -> Value {
        serde_json::from_slice(reply.json()).unwrap()
    }

    /// The reply to `request`, with no payload, as JSON.
    fn ask(module: &mut Module, request: Value) -> Value {
        json_of(&module.call(request.to_string().as_bytes(), None))
    }

    /// A block holding `bytes`.
    pub(super) fn block(bytes: &[u8]) -> Block {
        let mut block = Block::alloc(bytes.len()).unwrap();
        block.as_mut_slice().copy_from_slice(bytes);
        block
    }

    /// FastTree's input: a simulated alignment of 8 sequences.
    #[cfg(feature = "fasttree")]
    fn alignment() -> RecordBatch {
        use crate::test_util::{alignment_batch, simulated_alignment};
        alignment_batch(&simulated_alignment(8, 120))
    }

    /// bowtie2-build's input: the simulated reference.
    #[cfg(feature = "bowtie2")]
    fn reference() -> RecordBatch {
        use crate::test_util::{reference_batch, simulated_reference};
        reference_batch(&simulated_reference())
    }

    /// bowtie2-align's input: the simulated single-end reads, with their
    /// qualities.
    #[cfg(feature = "bowtie2")]
    fn reads() -> RecordBatch {
        use crate::test_util::{simulated_reads, simulated_reads_batches, simulated_reference};
        let [single, _] = simulated_reads_batches(&simulated_reads(&simulated_reference()));
        single
    }

    /// `batch` as an Arrow IPC stream.
    pub(super) fn stream(batch: &RecordBatch) -> Vec<u8> {
        encode_stream(Vec::new(), batch).unwrap()
    }

    /// The batch request of `tool` and `config`, with `batch_id`.
    pub(super) fn batch_json(tool: &str, config: &Value, batch_id: usize) -> Value {
        json!({"batch": {"tool": tool, "config": config, "batch_id": batch_id}})
    }

    /// The batch request of `tool` and `config`, with batch_id 7.
    fn batch_request(tool: &str, config: Value) -> Vec<u8> {
        batch_json(tool, &config, 7).to_string().into_bytes()
    }

    /// A tool's result without the time it took (`elapsed_ms`).
    pub(super) fn untimed(result: &Value) -> Value {
        let mut result = result.clone();
        if let Some(fields) = result.as_object_mut() {
            fields.remove("elapsed_ms");
        }
        result
    }

    /// A batch reply's outputs, read where the reply's JSON says they are,
    /// each decoded.
    fn outputs_of(reply: &Reply) -> Vec<(String, Vec<RecordBatch>)> {
        let json = json_of(reply);
        let listed = json["outputs"].as_array().unwrap();
        assert_eq!(listed.len(), reply.outputs.len());
        (listed.iter().zip(&reply.outputs))
            .map(|(listed, output)| {
                let (ptr, size) = (
                    listed["ptr"].as_u64().unwrap(),
                    listed["size"].as_u64().unwrap(),
                );
                assert_eq!(ptr as usize, output.stream.as_ptr() as usize);
                // SAFETY: the reply holds the stream at `ptr`, of `size` bytes.
                let bytes =
                    unsafe { std::slice::from_raw_parts(ptr as usize as *const u8, size as usize) };
                let batches = decode_stream(Buffer::from_vec(bytes.to_vec())).unwrap();
                (listed["label"].as_str().unwrap().to_string(), batches)
            })
            .collect()
    }

    /// A streaming context that runs `run` on each batch, and sets
    /// `dropped` when it is dropped.
    struct Context<F> {
        run: F,
        dropped: Arc<AtomicBool>,
    }

    impl<F> StreamingContext for Context<F>
    where
        F: FnMut(Vec<RecordBatch>) -> Result<ToolOutput, String> + Send,
    {
        fn run_batch(&mut self, input: Vec<RecordBatch>) -> Result<ToolOutput, String> {
            (self.run)(input)
        }
    }

    impl<F> Drop for Context<F> {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    /// A context that returns each input batch as an `echo` output, then a
    /// `count` output (one row: the input's rows), and the counts as its
    /// result. It records the address of the first batch's first buffer
    /// in `seen`.
    fn echo(seen: Arc<AtomicUsize>, dropped: Arc<AtomicBool>) -> Runner {
        let run = move |input: Vec<RecordBatch>| {
            if let Some(first) = input.first() {
                let address = first.column(0).to_data().buffers()[0].as_ptr() as usize;
                seen.store(address, Ordering::SeqCst);
            }
            let rows: usize = input.iter().map(RecordBatch::num_rows).sum();
            let result = json!({"batches": input.len(), "rows": rows});
            let mut outputs: Vec<(&'static str, RecordBatch)> =
                input.into_iter().map(|batch| ("echo", batch)).collect();
            outputs.push(("count", numbers(rows as i64)));
            Ok(ToolOutput { outputs, result })
        };
        Runner::Streaming(Box::new(Context { run, dropped }))
    }

    /// A streaming context whose batch panics, and whose drop sets
    /// `dropped`, then panics too.
    struct PanicsTwice {
        dropped: Arc<AtomicBool>,
    }

    impl StreamingContext for PanicsTwice {
        fn run_batch(&mut self, _input: Vec<RecordBatch>) -> Result<ToolOutput, String> {
            panic!("the test context panics")
        }
    }

    impl Drop for PanicsTwice {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
            panic!("the test context's drop panics")
        }
    }

    /// A module whose runners are the tests': `echo` for the tool `echo`,
    /// a context that panics for `panics`, and one whose drop panics as
    /// well for `panics-twice` (both `echo` and it set `dropped` when
    /// dropped); one that refuses every batch for `refuses`, a per-batch
    /// tool that panics on request for `panicky`; a panic for
    /// `opening-panics`, and an error for any other. Each runner's
    /// schema_version is 7. `opens` counts the opens tried, those that fail
    /// too.
    fn test_module(opens: Arc<AtomicUsize>, dropped: Arc<AtomicBool>) -> Module {
        let open = move |tool: &str, _config: &Value| {
            opens.fetch_add(1, Ordering::SeqCst);
            let runner = match tool {
                "echo" => echo(Arc::default(), Arc::clone(&dropped)),
                "panics" => Runner::Streaming(Box::new(PanickingContext)),
                "panics-twice" => Runner::Streaming(Box::new(PanicsTwice {
                    dropped: Arc::clone(&dropped),
                })),
                "panicky" => Runner::PerBatch(Box::new(PanicsOnRequest)),
                "refuses" => {
                    let run = |_| Err("the test tool refuses this batch".to_string());
                    Runner::Streaming(Box::new(Context {
                        run,
                        dropped: Arc::default(),
                    }))
                }
                "opening-panics" => panic!("the test tool cannot open"),
                _ => return Err(format!("{tool}: no such index")),
            };
            Ok((runner, 7))
        };
        Module {
            open: Some(Box::new(open)),
            ..Module::new()
        }
    }

    fn module() -> Module {
        test_module(Arc::default(), Arc::default())
    }

    /// The ABI's version: a change `wasm/ABI.md`, "Versions", names bumps
    /// it, and this value with it, in the same commit.
    #[test]
    fn test_abi_version_landmark() {
        assert_eq!(ABI_VERSION, 2);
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

    /// A payload on a kind that takes none is refused, naming the kind,
    /// and freed.
    #[test]
    fn test_only_a_batch_takes_a_payload() {
        let mut module = Module::new();
        for (kind, request) in [
            ("init", json!({"init": {}})),
            ("describe", json!({"describe": {"tool": "no-such"}})),
            ("fingerprint", json!({"fingerprint": {"tool": "no-such"}})),
            ("close", json!({"close": {}})),
        ] {
            let reply = module.call(request.to_string().as_bytes(), Block::alloc(3));
            assert_eq!(live::blocks(), 0, "{kind}");
            assert_eq!(
                json_of(&reply),
                json!({"success": false, "error": format!("{kind} takes no payload (got 3 bytes)")})
            );
        }
    }

    /// The fingerprint's string form is the native fingerprint's; a
    /// missing config is null, as natively.
    #[test]
    fn test_fingerprint_is_the_natives() {
        let mut module = Module::new();
        let config = json!({"b": 1, "a": [2, {"d": 3, "c": 4}]});
        let reordered = json!({"a": [2, {"c": 4, "d": 3}], "b": 1});
        let native = Fingerprint::new("prodigal", &config).json();
        for config in [config, reordered] {
            let reply = ask(
                &mut module,
                json!({"fingerprint": {"tool": "prodigal", "config": config}}),
            );
            let expected = json!({"success": true, "fingerprint": native, "threads": 0});
            assert_eq!(reply, expected);
        }
        let reply = ask(&mut module, json!({"fingerprint": {"tool": "prodigal"}}));
        assert_eq!(
            reply["fingerprint"],
            Fingerprint::new("prodigal", &Value::Null).json()
        );
    }

    /// The fingerprint's reply says how many threads a run with that config
    /// starts (the tool's `threads`), for a host that sizes an instance's
    /// pool of threads from it; a tool the build does not have starts none.
    #[test]
    fn test_fingerprint_says_the_threads_a_run_starts() {
        let mut module = Module::new();
        let ask_threads = |module: &mut Module, tool: &str, config: Value| {
            ask(
                module,
                json!({"fingerprint": {"tool": tool, "config": config}}),
            )["threads"]
                .clone()
        };
        assert_eq!(
            ask_threads(&mut module, "no-such", json!({"nthreads": 2})),
            json!(0)
        );
        #[cfg(feature = "bowtie2")]
        {
            use crate::tools::ThreadLimit;
            let config = json!({"index_path": "/x", "nthreads": 2});
            let expected = if ThreadLimit::for_build(true) == ThreadLimit::One {
                0
            } else {
                4
            };
            assert_eq!(
                ask_threads(&mut module, "bowtie2-align", config),
                json!(expected)
            );
            let config = json!({"index_path": "/x", "nthreads": 1});
            assert_eq!(ask_threads(&mut module, "bowtie2-align", config), json!(0));
        }
    }

    /// A batch's payload is read where it lies, and its outputs are in the
    /// reply, at the addresses its JSON gives, until it is freed; the
    /// payload is freed by the time the call returns.
    #[test]
    fn test_a_batch_reads_its_payload_in_place_and_returns_its_outputs() {
        let seen = Arc::new(AtomicUsize::new(0));
        let mut module = module();
        let opened = Arc::clone(&seen);
        module.open = Some(Box::new(move |_, _| {
            Ok((echo(Arc::clone(&opened), Arc::default()), 7))
        }));
        let input = numbers(1000);
        let payload = block(&stream(&input));
        let (start, len) = (payload.addr(), payload.len());
        let reply = module.call(&batch_request("echo", json!({})), Some(payload));
        assert_eq!(live::blocks(), 0);
        let json = json_of(&reply);
        assert_eq!(json["success"], true, "{json}");
        let keys: Vec<&String> = json.as_object().unwrap().keys().collect();
        assert_eq!(
            keys,
            ["batch_id", "outputs", "result", "schema_version", "success"]
        );
        for output in json["outputs"].as_array().unwrap() {
            let keys: Vec<&String> = output.as_object().unwrap().keys().collect();
            assert_eq!(keys, ["label", "ptr", "size"]);
        }
        assert_eq!(json["schema_version"], 7);
        assert_eq!(json["batch_id"], 7);
        assert_eq!(json["result"], json!({"batches": 1, "rows": 1000}));
        assert!(json.get("dead").is_none());
        let address = seen.load(Ordering::SeqCst);
        assert!(
            (start..start + len).contains(&address),
            "{address:#x} outside the payload"
        );
        let outputs = outputs_of(&reply);
        let labels: Vec<&str> = outputs.iter().map(|(label, _)| label.as_str()).collect();
        assert_eq!(labels, ["echo", "count"]);
        assert_eq!(outputs[0].1, vec![input]);
        assert_eq!(outputs[1].1, vec![numbers(1000)]);
    }

    /// No payload is a batch with no input; a batch without a batch_id
    /// gets a reply without one.
    #[test]
    fn test_no_payload_is_a_batch_with_no_input() {
        let mut module = module();
        let request = json!({"batch": {"tool": "echo", "config": {}}});
        let reply = module.call(request.to_string().as_bytes(), None);
        let json = json_of(&reply);
        assert_eq!(json["result"], json!({"batches": 0, "rows": 0}), "{json}");
        assert!(json.get("batch_id").is_none());
        let labels: Vec<String> = outputs_of(&reply)
            .into_iter()
            .map(|(label, _)| label)
            .collect();
        assert_eq!(labels, ["count"]);
    }

    /// The payload is freed on every path, the batch's refusals included.
    #[test]
    fn test_the_payload_is_freed_on_every_path() {
        /// A request with a payload, sent after `setup` (without one).
        struct Case<'a> {
            name: &'a str,
            setup: Option<Vec<u8>>,
            request: Vec<u8>,
            payload: &'a [u8],
        }
        let good = stream(&numbers(10));
        let echo = batch_request("echo", json!({}));
        let panics = batch_request("panics", json!({}));
        let case = |name, setup: Option<&Vec<u8>>, request: &[u8], payload| Case {
            name,
            setup: setup.cloned(),
            request: request.to_vec(),
            payload,
        };
        let cases = [
            case("a batch", None, &echo, &good),
            case("an input that is not Arrow", None, &echo, b"not arrow"),
            case(
                "another fingerprint",
                Some(&echo),
                &batch_request("echo", json!({"x": 1})),
                &good,
            ),
            case(
                "a runner that does not open",
                None,
                &batch_request("missing", json!({})),
                &good,
            ),
            case("a dead instance", Some(&panics), &panics, &good),
            case("a batch that panics", None, &panics, &good),
            case(
                "a batch the tool refuses",
                None,
                &batch_request("refuses", json!({})),
                &good,
            ),
            case(
                "a runner that panics opening",
                None,
                &batch_request("opening-panics", json!({})),
                &good,
            ),
            case("a request that is not JSON", None, b"{", &good),
            case("an unknown kind", None, br#"{"nope":{}}"#, &good),
            case(
                "an unknown field",
                None,
                br#"{"batch":{"tool":"echo","x":1}}"#,
                &good,
            ),
            case("a kind without a payload", None, br#"{"init":{}}"#, &good),
        ];
        for Case {
            name,
            setup,
            request,
            payload,
        } in cases
        {
            let mut module = module();
            if let Some(setup) = setup {
                module.call(&setup, None);
            }
            let reply = module.call(&request, Some(block(payload)));
            let reply = String::from_utf8_lossy(reply.json()).into_owned();
            assert_eq!(live::blocks(), 0, "{name}: {reply}");
        }
    }

    /// The first batch binds the instance to its fingerprint (key order
    /// aside); a batch of another is refused, naming both, until `close`.
    #[test]
    fn test_an_instance_serves_one_fingerprint() {
        let opens = Arc::new(AtomicUsize::new(0));
        let mut module = test_module(Arc::clone(&opens), Arc::default());
        let run = |module: &mut Module, config: Value| {
            json_of(&module.call(&batch_request("echo", config), None))
        };
        assert_eq!(run(&mut module, json!({"a": 1, "b": 2}))["success"], true);
        assert_eq!(run(&mut module, json!({"b": 2, "a": 1}))["success"], true);
        assert_eq!(opens.load(Ordering::SeqCst), 1);
        let refused = run(&mut module, json!({"a": 1}));
        let bound = Fingerprint::new("echo", &json!({"a": 1, "b": 2})).json();
        let asked = Fingerprint::new("echo", &json!({"a": 1})).json();
        let error = format!("this instance serves {bound}, not {asked}: close it to serve another");
        assert_eq!(
            refused,
            json!({"success": false, "error": error, "batch_id": 7})
        );
        assert_eq!(
            ask(&mut module, json!({"close": {}})),
            json!({"success": true})
        );
        assert_eq!(run(&mut module, json!({"a": 1}))["success"], true);
        assert_eq!(opens.load(Ordering::SeqCst), 2);
    }

    /// A runner that does not open binds nothing: the instance serves the
    /// next batch's fingerprint.
    #[test]
    fn test_a_runner_that_does_not_open_binds_nothing() {
        let mut module = module();
        let reply = json_of(&module.call(&batch_request("missing", json!({})), None));
        assert_eq!(
            reply,
            json!({"success": false, "error": "missing: no such index", "batch_id": 7})
        );
        let reply = json_of(&module.call(&batch_request("echo", json!({})), None));
        assert_eq!(reply["success"], true, "{reply}");
    }

    /// A panic while the runner opens is the batch's refusal, under its id,
    /// and binds nothing.
    #[test]
    fn test_a_panic_opening_the_runner_binds_nothing() {
        let mut module = module();
        let reply = json_of(&module.call(&batch_request("opening-panics", json!({})), None));
        let error = "Tool 'opening-panics' panicked opening its runner: the test tool cannot open";
        assert_eq!(
            reply,
            json!({"success": false, "error": error, "batch_id": 7})
        );
        let reply = json_of(&module.call(&batch_request("echo", json!({})), None));
        assert_eq!(reply["success"], true, "{reply}");
    }

    /// An unknown tool, with the registered tools, is refused under the
    /// batch's id.
    #[test]
    fn test_a_batch_of_an_unknown_tool_is_refused() {
        let reply = json_of(&Module::new().call(&batch_request("no-such", json!({})), None));
        assert_eq!(
            reply,
            json!({"success": false, "error": "Unknown tool: no-such", "batch_id": 7})
        );
    }

    /// `close` drops the runner (a streaming context's C `destroy` runs
    /// then), and closing an instance that serves none succeeds.
    #[test]
    fn test_close_drops_the_runner() {
        let dropped = Arc::new(AtomicBool::new(false));
        let mut module = test_module(Arc::default(), Arc::clone(&dropped));
        assert_eq!(
            ask(&mut module, json!({"close": {}})),
            json!({"success": true})
        );
        module.call(&batch_request("echo", json!({})), None);
        assert!(!dropped.load(Ordering::SeqCst));
        assert_eq!(
            ask(&mut module, json!({"close": {}})),
            json!({"success": true})
        );
        assert!(dropped.load(Ordering::SeqCst));
    }

    /// A panic in a streaming context's batch drops the context: that
    /// reply and every later batch reply say `dead`, the batches refused at
    /// once, after a `close` too, while the other kinds answer.
    #[test]
    fn test_a_panic_drops_the_streaming_context() {
        let mut module = module();
        let panics = batch_request("panics", json!({}));
        let first = json_of(&module.call(&panics, None));
        let error = first["error"].as_str().unwrap();
        assert!(
            error.contains("Tool 'panics' panicked handling this batch: the test context panics"),
            "{error}"
        );
        assert_eq!(
            (&first["dead"], &first["batch_id"]),
            (&json!(true), &json!(7))
        );
        // Every later batch is refused, of any fingerprint, after a close
        // too: the instance is discarded, not reused.
        let dead = json!({
            "success": false,
            "error": "this instance is dead (a batch of tool 'panics' panicked): discard it",
            "batch_id": 7,
            "dead": true,
        });
        assert_eq!(json_of(&module.call(&panics, None)), dead);
        let echo = batch_request("echo", json!({}));
        assert_eq!(json_of(&module.call(&echo, None)), dead);
        assert_eq!(ask(&mut module, json!({"init": {}}))["success"], true);
        let tool = &list_tools()[0];
        assert_eq!(
            ask(&mut module, json!({"describe": {"tool": tool}}))["success"],
            true
        );
        assert_eq!(
            ask(&mut module, json!({"fingerprint": {"tool": "panics"}}))["success"],
            true
        );
        assert_eq!(
            ask(&mut module, json!({"close": {}})),
            json!({"success": true})
        );
        assert_eq!(json_of(&module.call(&echo, None)), dead);
        let payload = block(&stream(&numbers(3)));
        assert_eq!(json_of(&module.call(&echo, Some(payload))), dead);
        assert_eq!(live::blocks(), 0);
    }

    /// A context dropped after its batch panicked, whose drop panics too,
    /// still leaves the instance dead, the batch answered: the drop is
    /// guarded as the batch is.
    #[test]
    fn test_a_context_whose_drop_panics_leaves_the_instance_dead() {
        let dropped = Arc::new(AtomicBool::new(false));
        let mut module = test_module(Arc::default(), Arc::clone(&dropped));
        let first = json_of(&module.call(&batch_request("panics-twice", json!({})), None));
        let error = first["error"].as_str().unwrap();
        assert!(error.contains("panicked handling this batch"), "{error}");
        assert_eq!(first["dead"], true, "{first}");
        assert!(
            dropped.load(Ordering::SeqCst),
            "the context was not dropped"
        );
        assert_eq!(
            ask(&mut module, json!({"close": {}})),
            json!({"success": true})
        );
        let echo = json_of(&module.call(&batch_request("echo", json!({})), None));
        assert_eq!(echo["dead"], true, "{echo}");
    }

    /// A per-batch runner holds no state: after a batch panics, the next
    /// runs the tool again, and the instance is not dead.
    #[test]
    fn test_a_per_batch_runner_runs_on_after_a_panic() {
        let mut module = module();
        let request = batch_request("panicky", json!({"panic": true}));
        for _ in 0..2 {
            let reply = json_of(&module.call(&request, None));
            let error = reply["error"].as_str().unwrap();
            assert!(
                error.contains("panicked handling this batch: asked to panic"),
                "{error}"
            );
            assert!(reply.get("dead").is_none(), "{reply}");
        }
    }

    /// An output longer than the instance's cap fails the batch, and the
    /// instance answers on.
    #[test]
    fn test_an_output_longer_than_the_cap_fails_the_batch() {
        let mut module = module();
        module.output_cap = 4096;
        let payload = block(&stream(&numbers(1000)));
        let reply = json_of(&module.call(&batch_request("echo", json!({})), Some(payload)));
        let error = reply["error"].as_str().unwrap();
        assert!(
            error.contains("an output longer than 4096 bytes"),
            "{error}"
        );
        assert_eq!(live::blocks(), 0);
        let reply = json_of(&module.call(&batch_request("echo", json!({})), None));
        assert_eq!(reply["success"], true, "{reply}");
    }

    /// A request the module cannot read is refused: the reply says why,
    /// and has nothing else.
    #[test]
    fn test_unreadable_requests_are_refused() {
        let cases: [(&[u8], &str); 12] = [
            (b"", "EOF while parsing"),
            (b"{", "EOF while parsing"),
            (b"\xff", "expected value"),
            (b"{\"describe\":{\"tool\":\"\xff\"}}", "invalid unicode"),
            (b"[]", "expected"),
            (br#"{"nope":{}}"#, "unknown variant `nope`"),
            (br#"{"init":{"x":1}}"#, "unknown field `x`"),
            (
                br#"{"batch":{"tool":"t","shm_input":"/x"}}"#,
                "unknown field `shm_input`",
            ),
            (br#"{"batch":{"config":{}}}"#, "missing field `tool`"),
            (br#"{"batch":{"tool":"t","batch_id":-1}}"#, "invalid value"),
            (br#"{"init":{},"close":{}}"#, ""),
            (
                br#"{"batch":{"tool":"t","batch_id":3,"x":1}}"#,
                "unknown field `x`",
            ),
        ];
        let mut module = module();
        for (request, wanted) in cases {
            let reply = json_of(&module.call(request, None));
            let error = reply["error"].as_str().unwrap_or_else(|| panic!("{reply}"));
            assert!(
                error.starts_with("request: ") && error.contains(wanted),
                "{error}"
            );
            assert_eq!(reply.as_object().unwrap().len(), 2, "{reply}");
        }
        let reply =
            json_of(&module.call(&batch_request("echo", json!({})), Some(block(b"not arrow"))));
        let error = reply["error"].as_str().unwrap();
        assert!(error.contains("Arrow IPC"), "{error}");
        assert_eq!(reply["batch_id"], 7);
    }

    /// A tool through the module: the reply is what calling it directly
    /// gives (but for the time it took), its outputs read back from the
    /// reply.
    fn assert_module_runs_as_the_tool(
        module: &mut Module,
        tool: &str,
        config: Value,
        input: RecordBatch,
    ) {
        let reply = module.call(
            &batch_request(tool, config.clone()),
            Some(block(&stream(&input))),
        );
        let json = json_of(&reply);
        assert_eq!(json["success"], true, "{tool}: {json}");
        let (mut runner, schema_version) = tools::open(tool, &config).unwrap();
        let direct = runner.run(&config, vec![input]).unwrap();
        assert_eq!(json["schema_version"], schema_version);
        assert_eq!(untimed(&json["result"]), untimed(&direct.result), "{tool}");
        let outputs = outputs_of(&reply);
        let direct: Vec<(String, Vec<RecordBatch>)> = (direct.outputs.into_iter())
            .map(|(label, batch)| (label.to_string(), vec![batch]))
            .collect();
        assert_eq!(outputs, direct, "{tool}");
    }

    #[cfg(feature = "prodigal")]
    #[test]
    fn test_prodigal_through_the_module() {
        let mut module = Module::new();
        let input = crate::test_util::anthus_batch();
        assert_module_runs_as_the_tool(&mut module, "prodigal", json!({}), input);
    }

    #[cfg(feature = "fasttree")]
    #[test]
    fn test_fasttree_through_the_module() {
        let config = json!({"seq_type": "nucleotide", "bootstrap": 0});
        assert_module_runs_as_the_tool(&mut Module::new(), "fasttree", config, alignment());
    }

    /// bowtie2-build writes its index through the module; after `close`,
    /// the same instance aligns against it.
    #[cfg(feature = "bowtie2")]
    #[test]
    fn test_bowtie2_through_the_module() {
        let dir = crate::test_util::scratch_dir();
        let index = dir.path().join("ref").to_string_lossy().into_owned();
        let mut module = Module::new();
        let build = batch_request("bowtie2-build", json!({"index_path": index}));
        let reply = json_of(&module.call(&build, Some(block(&stream(&reference())))));
        assert_eq!(reply["success"], true, "{reply}");
        assert!(reply["outputs"].as_array().unwrap().is_empty());
        assert_eq!(ask(&mut module, json!({"close": {}}))["success"], true);
        let config = json!({"index_path": index, "nthreads": 1});
        assert_module_runs_as_the_tool(&mut module, "bowtie2-align", config, reads());
    }

    /// The payloads of the JavaScript tests in wasm/test/, written to the
    /// directory `GB_ABI_PAYLOADS` names, if it is set (scripts/check-wasm.sh
    /// sets it); each is an Arrow IPC stream, named `<name>.arrows`.
    #[test]
    fn test_the_javascript_tests_payloads() {
        let mut payloads: Vec<(&str, RecordBatch)> = Vec::new();
        #[cfg(feature = "prodigal")]
        payloads.extend([("anthus", crate::test_util::anthus_batch())]);
        #[cfg(feature = "fasttree")]
        payloads.extend([("alignment", alignment())]);
        #[cfg(feature = "bowtie2")]
        payloads.extend([("reference", reference()), ("reads", reads())]);
        let dir = std::env::var("GB_ABI_PAYLOADS").ok();
        if let Some(dir) = &dir {
            std::fs::create_dir_all(dir).unwrap();
        }
        for (name, batch) in payloads {
            let bytes = stream(&batch);
            assert_eq!(
                decode_stream(Buffer::from_vec(bytes.clone())).unwrap(),
                vec![batch]
            );
            if let Some(dir) = &dir {
                std::fs::write(format!("{dir}/{name}.arrows"), bytes).unwrap();
            }
        }
    }
}
