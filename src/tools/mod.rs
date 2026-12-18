// A build with some tool families leaves the helpers only the others use
// unused; the build with every family is the one that reports dead code.
#![cfg_attr(
    not(all(feature = "bowtie2", feature = "fasttree", feature = "prodigal")),
    allow(dead_code)
)]

#[cfg(feature = "bowtie2")]
pub mod bowtie2_align;
#[cfg(feature = "bowtie2")]
pub mod bowtie2_build;
#[cfg(feature = "bowtie2")]
pub mod bowtie2_ffi;
#[cfg(feature = "fasttree")]
pub mod fasttree;
#[cfg(feature = "prodigal")]
pub mod prodigal;
#[cfg(feature = "prodigal")]
pub mod prodigal_train;

use arrow::array::{Array, AsArray, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use std::ffi::CString;
use std::os::raw::c_int;

/// Description of an Arrow schema field for introspection.
#[derive(Clone, Copy, serde::Serialize)]
pub struct FieldDescription {
    pub name: &'static str,
    pub arrow_type: &'static str,
    pub nullable: bool,
    pub description: &'static str,
}

impl FieldDescription {
    pub const fn new(
        name: &'static str,
        arrow_type: &'static str,
        nullable: bool,
        description: &'static str,
    ) -> Self {
        Self {
            name,
            arrow_type,
            nullable,
            description,
        }
    }
}

/// The Arrow schema of an output's described columns (`arrow_type` in
/// Arrow's notation, e.g. "Int32", "Utf8"), so a tool lists them once.
pub(crate) fn arrow_schema(fields: &[FieldDescription]) -> Result<Schema, String> {
    let field = |f: &FieldDescription| {
        let data_type = f.arrow_type.parse::<DataType>();
        let data_type = data_type.map_err(|e| format!("column {}: {e}", f.name))?;
        Ok(Field::new(f.name, data_type, f.nullable))
    };
    let fields: Result<Vec<Field>, String> = fields.iter().map(field).collect();
    Ok(Schema::new(fields?))
}

/// Description of one of a tool's outputs: its label (as the response
/// carries it) and its Arrow schema.
#[derive(serde::Serialize)]
pub struct OutputDescription {
    pub label: &'static str,
    pub schema: &'static [FieldDescription],
}

/// Description of a config parameter for introspection.
#[derive(serde::Serialize)]
pub struct ConfigParam {
    pub name: &'static str,
    pub param_type: &'static str,
    pub default: serde_json::Value,
    pub description: &'static str,
    /// If non-empty, the allowed values for this parameter, of its type.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub allowed_values: Vec<serde_json::Value>,
}

// --- Config knobs ---

/// Convert a JSON-decoded integer into the `c_int` width the C library
/// expects, with a positive overflow guard. Negative-value range checks
/// remain per-knob (some knobs accept 0 as "auto sentinel", others
/// require strictly positive).
pub(crate) fn checked_cint(name: &str, v: impl Into<i128>) -> Result<c_int, String> {
    let v = v.into();
    if v > c_int::MAX as i128 {
        return Err(format!(
            "{name}={v} exceeds C int range (max {})",
            c_int::MAX
        ));
    }
    if v < c_int::MIN as i128 {
        return Err(format!("{name}={v} below C int range (min {})", c_int::MIN));
    }
    Ok(v as c_int)
}

// --- Input ---
//
// An input error names its input row where there is one: 1-based, counted
// across the request's record batches.

/// A batch's Utf8 column by name; one missing or of another type is
/// refused.
pub(crate) fn utf8_column<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<&'a StringArray, String> {
    optional_utf8_column(batch, name)?.ok_or_else(|| format!("Input missing '{name}' column"))
}

/// As `utf8_column`, for a column the input may leave out.
pub(crate) fn optional_utf8_column<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<Option<&'a StringArray>, String> {
    (batch.column_by_name(name))
        .map(|c| (c.as_string_opt::<i32>()).ok_or_else(|| format!("'{name}' column is not Utf8")))
        .transpose()
}

/// Value `i` of a Utf8 column, which is input row `row`; a null is refused.
pub(crate) fn non_null<'a>(
    column: &'a StringArray,
    i: usize,
    row: usize,
    name: &str,
) -> Result<&'a str, String> {
    if column.is_null(i) {
        return Err(format!("input row {row}: null {name}"));
    }
    Ok(column.value(i))
}

/// C strings of a column's values, one per input row in order. A value
/// holding a NUL byte would reach the C library cut short, so it is
/// refused.
pub(crate) fn c_strings(values: &[String], column: &str) -> Result<Vec<CString>, String> {
    (values.iter().enumerate())
        .map(|(i, s)| CString::new(s.as_str()).map_err(|_| holds_nul(i + 1, column)))
        .collect()
}

/// As `c_strings`, for a nullable column; a null stays None.
pub(crate) fn c_optional_strings(
    values: &[Option<String>],
    column: &str,
) -> Result<Vec<Option<CString>>, String> {
    (values.iter().enumerate())
        .map(|(i, v)| {
            (v.as_deref().map(CString::new).transpose()).map_err(|_| holds_nul(i + 1, column))
        })
        .collect()
}

/// The refusal of a NUL byte in `column` at input row `row`.
pub(crate) fn holds_nul(row: usize, column: &str) -> String {
    format!("input row {row}: {column} holds a NUL byte")
}

/// Check that `config` is an object (null: no knobs) whose knobs are all
/// among `params` (the tool's --describe).
pub(crate) fn config_knobs_known(
    config: &serde_json::Value,
    params: &[ConfigParam],
) -> Result<(), String> {
    let knobs = match config {
        serde_json::Value::Null => return Ok(()),
        serde_json::Value::Object(knobs) => knobs,
        other => return Err(format!("config must be a JSON object, got {other}")),
    };
    match knobs.keys().find(|k| !params.iter().any(|p| p.name == *k)) {
        Some(unknown) => {
            let known: Vec<&str> = params.iter().map(|p| p.name).collect();
            Err(format!(
                "unknown config knob {unknown:?} (known: {})",
                known.join(", ")
            ))
        }
        None => Ok(()),
    }
}

/// A knob's value: `None` if absent or null, an error naming the knob if
/// `get` does not take it.
fn config_knob<'a, T>(
    config: &'a serde_json::Value,
    name: &str,
    what: &str,
    get: impl Fn(&'a serde_json::Value) -> Option<T>,
) -> Result<Option<T>, String> {
    match config.get(name) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(v) => get(v)
            .map(Some)
            .ok_or_else(|| format!("{name} must be {what}, got {v}")),
    }
}

pub(crate) fn config_bool(config: &serde_json::Value, name: &str) -> Result<Option<bool>, String> {
    config_knob(config, name, "a boolean", serde_json::Value::as_bool)
}

pub(crate) fn config_str<'a>(
    config: &'a serde_json::Value,
    name: &str,
) -> Result<Option<&'a str>, String> {
    config_knob(config, name, "a string", serde_json::Value::as_str)
}

pub(crate) fn config_f64(config: &serde_json::Value, name: &str) -> Result<Option<f64>, String> {
    config_knob(config, name, "a number", serde_json::Value::as_f64)
}

pub(crate) fn config_array<'a>(
    config: &'a serde_json::Value,
    name: &str,
) -> Result<Option<&'a Vec<serde_json::Value>>, String> {
    config_knob(config, name, "an array", serde_json::Value::as_array)
}

/// A JSON integer, signed or unsigned (`i128` holds both ranges).
fn json_integer(v: &serde_json::Value) -> Option<i128> {
    v.as_number()?.as_i128()
}

/// An integer knob (64-bit).
pub(crate) fn config_i64(config: &serde_json::Value, name: &str) -> Result<Option<i64>, String> {
    config_knob(config, name, "an integer", json_integer)?
        .map(|v| {
            i64::try_from(v)
                .map_err(|_| format!("{name}={v} exceeds 64-bit integer range (max {})", i64::MAX))
        })
        .transpose()
}

/// The values a build allows a library's thread-count knob.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ThreadLimit {
    /// Any count: a native build.
    Any,
    /// One: a WebAssembly build in which the library has no threads.
    One,
    /// Up to this many, the logical cores the JavaScript host reports: a
    /// WebAssembly build with threads, where each thread is a Worker.
    #[cfg_attr(
        not(all(target_os = "emscripten", target_feature = "atomics")),
        allow(dead_code)
    )]
    Cores(c_int),
}

impl ThreadLimit {
    /// The limit in this build for a library whose threads are pthreads
    /// (`pthreads`: bowtie2's are, FastTree's OpenMP is not), which a
    /// WebAssembly build has only with the `atomics` target feature.
    pub(crate) fn for_build(pthreads: bool) -> Self {
        if cfg!(not(target_os = "emscripten")) {
            return Self::Any;
        }
        #[cfg(all(target_os = "emscripten", target_feature = "atomics"))]
        if pthreads {
            extern "C" {
                /// navigator.hardwareConcurrency (under node, os.cpus()'s
                /// length).
                fn emscripten_num_logical_cores() -> c_int;
            }
            // SAFETY: takes nothing and reads a value of the JavaScript host.
            return Self::of_cores(unsafe { emscripten_num_logical_cores() });
        }
        let _ = pthreads;
        Self::One
    }

    /// The limit where the host reports `reported` logical cores: one that
    /// reports none (node's `os.cpus()` is empty in some sandboxes, and a
    /// browser may lack `navigator.hardwareConcurrency`) still runs one.
    #[cfg_attr(
        not(all(target_os = "emscripten", target_feature = "atomics")),
        allow(dead_code)
    )]
    pub(crate) fn of_cores(reported: c_int) -> Self {
        Self::Cores(reported.max(1))
    }
}

/// A thread-count knob's value, checked against `limit`: below 1 is
/// refused, and so is above what the build allows, each naming the knob.
pub(crate) fn thread_count(name: &str, n: c_int, limit: ThreadLimit) -> Result<c_int, String> {
    if n < 1 {
        return Err(format!("{name} must be >= 1 (got {n})"));
    }
    match limit {
        ThreadLimit::One if n > 1 => Err(format!(
            "{name} must be 1 in a WebAssembly build, which has no threads (got {n})"
        )),
        ThreadLimit::Cores(cores) if n > cores => Err(format!(
            "{name} must be at most {cores}, the logical cores the host reports, \
             each thread running on a Worker of its own (got {n})"
        )),
        _ => Ok(n),
    }
}

/// An integer knob, which must also fit a C int.
pub(crate) fn config_cint(config: &serde_json::Value, name: &str) -> Result<Option<c_int>, String> {
    config_knob(config, name, "an integer", json_integer)?
        .map(|v| checked_cint(name, v))
        .transpose()
}

/// Full tool description for programmatic introspection.
///
/// Three independent versions live on this surface; they govern
/// different things and must be bumped independently:
///
/// - **`schema_version`** — output Arrow schema only. Bump when
///   columns change name/type/nullability or when null-translation
///   semantics change. Lets a caller's columnar reader fail fast
///   on mismatched expectations. Adding/removing/renaming entries
///   in `input_schema` or `outputs` always implies an Arrow
///   schema change, so those changes bump `schema_version` (and
///   `describe_version` — they're not mutually exclusive).
/// - **`describe_version`** — `--describe` introspection surface.
///   Bump on any change to `config_params` (add/rename/remove,
///   type/default/allowed-values edit) OR to `response_metadata`
///   (which is documentation-only — it does not affect the Arrow
///   output schema). `input_schema` / `outputs` changes also
///   bump this, but they always co-bump `schema_version`.
/// - **`protocol_version`** — wire envelope (init/batch/shutdown
///   shape). Lives on the init reply, not here. Bump on any
///   breaking change to the JSON envelope.
///
/// A caller polling `--describe` for capability detection should
/// use `describe_version` to gate "does this tool advertise
/// knob X?". A caller decoding a batch response should check
/// `schema_version`. A caller speaking the wire protocol should
/// check `protocol_version`. None of the three is a substitute
/// for another.
#[derive(serde::Serialize)]
pub struct ToolDescription {
    pub name: &'static str,
    pub version: String,
    pub schema_version: u32,
    /// Bumped on any `--describe` surface change: `config_params`
    /// edits, `response_metadata` edits, or `input_schema` /
    /// `outputs` edits (the last two also co-bump
    /// `schema_version`, since they imply Arrow schema changes).
    /// See the struct doc-comment for the full bump policy.
    pub describe_version: u32,
    pub description: &'static str,
    pub config_params: Vec<ConfigParam>,
    pub input_schema: Vec<FieldDescription>,
    /// Every output a successful batch carries, in response order.
    pub outputs: Vec<OutputDescription>,
    pub response_metadata: Vec<FieldDescription>,
}

/// What a tool returns for one batch.
///
/// `outputs` are the batch's output tables, each one record batch under
/// its label, in the order the response lists them. They are the labels
/// and order of the tool's `ToolDescription::outputs`, which the tool's
/// tests check; at run time only a label's syntax is checked, when its
/// segment is named. `result` is the response's `result` JSON.
///
/// Each output record batch owns its memory. One must not view memory the
/// C library frees, since the front end writes it out after the call has
/// returned and the tool has released its C state.
#[derive(Debug)]
pub struct ToolOutput {
    pub outputs: Vec<(&'static str, RecordBatch)>,
    pub result: serde_json::Value,
}

/// A tool's loaded state for a run of batches under one config: an index,
/// a model. Created by `GplTool::create_streaming_context` and kept by the
/// fingerprint's worker, which calls `run_batch` once per batch, one at a
/// time. The `Drop` impl must call the C library's `destroy()`.
///
/// `Send` because a context is made on one thread, then used and dropped
/// on its worker's own thread, so the C state it holds must not be tied
/// to the thread that made it.
pub trait StreamingContext: Send {
    /// Run one batch against the context. Input, output and errors are
    /// those of `GplTool::execute`. An error fails only this batch: the
    /// context must stay usable for the next.
    fn run_batch(&mut self, input: Vec<RecordBatch>) -> Result<ToolOutput, String>;
}

/// A GPL tool, free of any transport: it takes decoded record batches and
/// returns record batches. A front end moves them between the tool and
/// the caller; natively that is `crate::frontend`.
///
/// `Send` so that a worker can make the tool on one thread and run it on
/// its own.
pub trait GplTool: Send {
    fn name(&self) -> &str;
    fn version(&self) -> String;
    /// Output Arrow schema version. Bump on any breaking schema change
    /// (new/removed/renamed columns, type changes) so consumers can fail fast.
    fn schema_version(&self) -> u32;
    fn describe(&self) -> ToolDescription;

    /// Run the tool on one batch.
    ///
    /// `input` is every record batch of the request's Arrow stream, in
    /// order; there may be none. Natively the record batches are read-only
    /// views of the caller's input segment. A tool must not keep them, or
    /// any array sliced from them, past the call: one kept keeps the whole
    /// input mapped, and a pointer the C library holds into them dangles
    /// once they drop. The tool takes them by value so that one which
    /// copies its input can drop them, and the mapping with them, before
    /// the C library runs. Natively the batches are one stream's and share
    /// its schema; a tool looks its columns up in each batch rather than
    /// rely on that.
    ///
    /// An `Err` becomes the error response, its message the response's
    /// `error`, and no output is written. On `Ok` the front end writes
    /// every output or, if one write fails, none.
    fn execute(
        &self,
        config: &serde_json::Value,
        input: Vec<RecordBatch>,
    ) -> Result<ToolOutput, String>;

    /// The tool's streaming context for `config`: `Ok(Some(ctx))` if the
    /// tool streams, `Ok(None)` if it does not (the default), and `Err`
    /// if the context cannot be made (a missing index, a bad config).
    fn create_streaming_context(
        &self,
        config: &serde_json::Value,
    ) -> Result<Option<Box<dyn StreamingContext>>, String> {
        let _ = config;
        Ok(None)
    }

    /// The threads a run with `config` starts besides the calling thread, in
    /// a WebAssembly build with threads, where each runs on a Worker from a
    /// pool the JavaScript host sizes from this before the instance starts.
    /// 0 for a tool that starts none (the default), and for a config whose
    /// thread count the tool refuses: that run fails before it starts any.
    #[cfg(any(target_os = "emscripten", test))]
    fn threads(&self, config: &serde_json::Value) -> u32 {
        let _ = config;
        0
    }
}

/// Registration entry for the tool registry. Each tool module calls
/// `inventory::submit!` with one of these to register itself.
pub struct ToolRegistration {
    pub(crate) create: fn() -> Box<dyn GplTool>,
}

inventory::collect!(ToolRegistration);

/// Return all registered tools.
fn all_tools() -> Vec<Box<dyn GplTool>> {
    inventory::iter::<ToolRegistration>
        .into_iter()
        .map(|reg| (reg.create)())
        .collect()
}

/// The registered tool named `name`.
fn find_tool(name: &str) -> Option<Box<dyn GplTool>> {
    (inventory::iter::<ToolRegistration>.into_iter())
        .map(|reg| (reg.create)())
        .find(|tool| tool.name() == name)
}

/// What a worker runs its batches on: the tool's streaming context, made
/// once for the worker's config, or, for a tool without one, the tool
/// itself, run afresh for each batch.
pub enum Runner {
    Streaming(Box<dyn StreamingContext>),
    PerBatch(Box<dyn GplTool>),
}

impl Runner {
    /// Run one batch. `config` is the batch's own (a per-batch tool reads
    /// it); a streaming context was made from the same config.
    pub fn run(
        &mut self,
        config: &serde_json::Value,
        input: Vec<RecordBatch>,
    ) -> Result<ToolOutput, String> {
        match self {
            Self::Streaming(ctx) => ctx.run_batch(input),
            Self::PerBatch(tool) => tool.execute(config, input),
        }
    }
}

/// The runner for the tool named `tool` under `config`, and the tool's
/// schema_version. The error names an unknown tool, or a streaming context
/// that cannot be made (e.g. a bowtie2 index not found), prefixed with the
/// tool's name; the caller surfaces it as it is.
pub fn open(tool: &str, config: &serde_json::Value) -> Result<(Runner, u32), String> {
    let found = find_tool(tool).ok_or_else(|| unknown_tool(tool))?;
    let schema_version = found.schema_version();
    match found.create_streaming_context(config) {
        Ok(Some(ctx)) => Ok((Runner::Streaming(ctx), schema_version)),
        Ok(None) => Ok((Runner::PerBatch(found), schema_version)),
        Err(e) => Err(format!("{tool}: {e}")),
    }
}

/// The error for a tool that is not registered.
pub fn unknown_tool(tool: &str) -> String {
    format!("Unknown tool: {tool}")
}

/// List available tool names.
pub fn list_tools() -> Vec<String> {
    all_tools().iter().map(|t| t.name().to_string()).collect()
}

/// Describe a specific tool, or None if not found.
pub fn describe_tool(name: &str) -> Option<ToolDescription> {
    find_tool(name).map(|t| t.describe())
}

/// The threads a run of `name` with `config` starts (`GplTool::threads`):
/// none for a tool this build does not have. The WebAssembly module's (the
/// native daemon's workers are processes and threads of their own).
#[cfg(any(target_os = "emscripten", test))]
pub fn tool_threads(name: &str, config: &serde_json::Value) -> u32 {
    find_tool(name).map_or(0, |t| t.threads(config))
}

/// (name, schema_version) for every registered tool, sorted by name for
/// stable JSON output. Used by the init reply's `tools` registry
/// advertisement.
pub fn registered_tools_with_versions() -> Vec<crate::protocol::ToolEntry> {
    let mut entries: Vec<crate::protocol::ToolEntry> = all_tools()
        .iter()
        .map(|t| crate::protocol::ToolEntry {
            name: t.name().to_string(),
            schema_version: t.schema_version(),
        })
        .collect();
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    entries
}

/// Version info for gpl-boundary and all tools.
pub fn version_info() -> serde_json::Value {
    let tools: serde_json::Value = all_tools()
        .iter()
        .map(|t| {
            serde_json::json!({
                "name": t.name(),
                "version": t.version(),
            })
        })
        .collect();

    serde_json::json!({
        "gpl_boundary": env!("CARGO_PKG_VERSION"),
        "tools": tools,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The tools of the families this build enables, sorted.
    fn enabled_tools() -> Vec<&'static str> {
        let mut names = Vec::new();
        if cfg!(feature = "bowtie2") {
            names.extend(["bowtie2-align", "bowtie2-build"]);
        }
        if cfg!(feature = "fasttree") {
            names.push("fasttree");
        }
        if cfg!(feature = "prodigal") {
            names.extend(["prodigal", "prodigal-train"]);
        }
        names
    }

    /// The registry is a contract: the init reply advertises it and miint
    /// detects capabilities from it, so a tool added or dropped by accident
    /// fails here. A build registers the tools of the families it enables.
    #[test]
    fn test_registry_is_exactly_the_supported_tools() {
        let mut names = list_tools();
        names.sort();
        assert_eq!(names, enabled_tools());
        if cfg!(all(
            feature = "bowtie2",
            feature = "fasttree",
            feature = "prodigal"
        )) {
            assert_eq!(
                names,
                [
                    "bowtie2-align",
                    "bowtie2-build",
                    "fasttree",
                    "prodigal",
                    "prodigal-train"
                ]
            );
        }
    }

    /// A required column missing or not Utf8 is refused, naming it; an
    /// optional one may be absent.
    #[test]
    fn test_utf8_columns_are_looked_up_by_name_and_type() {
        use arrow::array::{ArrayRef, Int32Array};
        use std::sync::Arc;
        let batch = RecordBatch::try_from_iter([
            ("name", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
            ("count", Arc::new(Int32Array::from(vec![1])) as ArrayRef),
        ])
        .unwrap();
        assert_eq!(utf8_column(&batch, "name").unwrap().value(0), "a");
        assert_eq!(
            utf8_column(&batch, "sequence").unwrap_err(),
            "Input missing 'sequence' column"
        );
        assert_eq!(
            utf8_column(&batch, "count").unwrap_err(),
            "'count' column is not Utf8"
        );
        assert!(optional_utf8_column(&batch, "qual1").unwrap().is_none());
        assert!(optional_utf8_column(&batch, "name").unwrap().is_some());
        assert_eq!(
            optional_utf8_column(&batch, "count").unwrap_err(),
            "'count' column is not Utf8"
        );
    }

    #[test]
    fn test_c_strings_name_the_row_of_a_nul_byte() {
        let values = ["a".to_string(), "b\0".to_string()];
        let err = c_strings(&values, "name").unwrap_err();
        assert_eq!(err, "input row 2: name holds a NUL byte");
        let optional = [None, Some("q".to_string()), Some("\0".to_string())];
        let err = c_optional_strings(&optional, "qual1").unwrap_err();
        assert_eq!(err, "input row 3: qual1 holds a NUL byte");
        let ok = c_optional_strings(&optional[..2], "qual1").unwrap();
        assert!(ok[0].is_none());
        assert_eq!(ok[1].as_deref(), Some(c"q"));
    }

    /// The integer knob readers name the knob and the range a value is
    /// past, and `thread_count` refuses below 1.
    #[test]
    fn test_integer_knobs_name_the_range() {
        let past_i64 = serde_json::json!({"seed": u64::MAX});
        let err = config_i64(&past_i64, "seed").unwrap_err();
        assert!(err.contains("seed") && err.contains("64-bit"), "{err}");
        let max = serde_json::json!({"seed": i64::MAX});
        assert_eq!(config_i64(&max, "seed"), Ok(Some(i64::MAX)));
        let past_cint = serde_json::json!({"k": 1_i64 << 31});
        let err = config_cint(&past_cint, "k").unwrap_err();
        assert!(err.contains("k=") && err.contains("C int"), "{err}");

        assert_eq!(thread_count("nthreads", 1, ThreadLimit::One), Ok(1));
        assert_eq!(thread_count("nthreads", 4, ThreadLimit::Any), Ok(4));
        let err = thread_count("nthreads", 0, ThreadLimit::Any).unwrap_err();
        assert!(err.contains("nthreads") && err.contains(">= 1"), "{err}");
        let err = thread_count("threads", 2, ThreadLimit::One).unwrap_err();
        assert!(
            err.contains("threads") && err.contains("WebAssembly"),
            "{err}"
        );
    }

    /// In a WebAssembly build with threads a thread-count knob may ask for
    /// up to the cores the host reports, and is refused past them, naming
    /// the knob and the cores.
    #[test]
    fn test_thread_counts_up_to_the_cores() {
        assert_eq!(thread_count("nthreads", 4, ThreadLimit::Cores(4)), Ok(4));
        let err = thread_count("nthreads", 5, ThreadLimit::Cores(4)).unwrap_err();
        assert!(
            err.contains("nthreads") && err.contains("at most 4") && err.contains("got 5"),
            "{err}"
        );
        let err = thread_count("nthreads", 0, ThreadLimit::Cores(4)).unwrap_err();
        assert!(err.contains(">= 1"), "{err}");
    }

    /// A host that reports no logical cores (node's `os.cpus()` is empty in
    /// some sandboxes) still runs one thread: one is allowed, two are not.
    #[test]
    fn test_no_cores_reported_allows_one_thread() {
        assert_eq!(ThreadLimit::of_cores(8), ThreadLimit::Cores(8));
        assert_eq!(ThreadLimit::of_cores(0), ThreadLimit::Cores(1));
        assert_eq!(ThreadLimit::of_cores(-1), ThreadLimit::Cores(1));
        assert_eq!(thread_count("nthreads", 1, ThreadLimit::of_cores(0)), Ok(1));
        assert!(thread_count("nthreads", 2, ThreadLimit::of_cores(0)).is_err());
    }

    /// Natively a library's threads are any count; a WebAssembly build
    /// allows a library without pthreads one, and one with them the host's
    /// cores where the build has threads.
    #[test]
    fn test_thread_limit_of_this_build() {
        let (openmp, pthreads) = (ThreadLimit::for_build(false), ThreadLimit::for_build(true));
        if cfg!(not(target_os = "emscripten")) {
            assert_eq!((openmp, pthreads), (ThreadLimit::Any, ThreadLimit::Any));
        } else if cfg!(target_feature = "atomics") {
            assert_eq!(openmp, ThreadLimit::One);
            assert!(
                matches!(pthreads, ThreadLimit::Cores(n) if n >= 1),
                "{pthreads:?}"
            );
        } else {
            assert_eq!((openmp, pthreads), (ThreadLimit::One, ThreadLimit::One));
        }
    }

    #[test]
    fn test_open_unknown_tool() {
        match open("nonexistent", &serde_json::json!({})) {
            Err(e) => assert!(e.contains("Unknown tool: nonexistent")),
            Ok(_) => panic!("Expected Err for unknown tool"),
        }
    }

    /// A tool without a streaming context runs per batch; one with runs
    /// its context; one whose context cannot be made is an error naming
    /// the tool. Each comes with the tool's schema_version.
    #[test]
    fn test_open_gives_each_tool_its_runner_or_its_error() {
        let schema_version = |name: &str| describe_tool(name).unwrap().schema_version;
        if cfg!(feature = "fasttree") {
            match open("fasttree", &serde_json::json!({})) {
                Ok((Runner::PerBatch(tool), sv)) => {
                    assert_eq!(tool.name(), "fasttree");
                    assert_eq!(sv, schema_version("fasttree"));
                }
                Ok((Runner::Streaming(_), _)) => panic!("fasttree has no streaming context"),
                Err(e) => panic!("fasttree: {e}"),
            }
        }
        if cfg!(feature = "prodigal") {
            match open("prodigal", &serde_json::json!({})) {
                Ok((Runner::Streaming(_), sv)) => assert_eq!(sv, schema_version("prodigal")),
                Ok((Runner::PerBatch(_), _)) => panic!("prodigal streams"),
                Err(e) => panic!("prodigal: {e}"),
            }
        }
        if cfg!(feature = "bowtie2") {
            let config = serde_json::json!({"index_path": "/nonexistent/idx"});
            match open("bowtie2-align", &config) {
                Err(e) => assert!(e.starts_with("bowtie2-align: ")),
                Ok(_) => panic!("bowtie2-align opened without an index"),
            }
        }
    }

    #[cfg(feature = "fasttree")]
    #[test]
    fn test_describe_from_registry() {
        let desc = describe_tool("fasttree");
        assert!(desc.is_some());
        let desc = desc.unwrap();
        assert_eq!(desc.name, "fasttree");
        assert!(!desc.config_params.is_empty());
        assert!(!desc.input_schema.is_empty());
        assert!(!desc.outputs.is_empty());
    }

    /// Every registered tool must advertise a non-zero `describe_version`
    /// and a non-zero `schema_version`. The two are independent (each
    /// has its own bump policy — see the `ToolDescription` doc-comment).
    #[test]
    fn test_every_tool_describe_version_set() {
        let names = list_tools();
        assert!(!names.is_empty(), "tool registry must not be empty");
        for name in &names {
            let desc = describe_tool(name).expect("registered tool must describe");
            assert!(
                desc.describe_version >= 1,
                "{name} describe_version must be >= 1, got {}",
                desc.describe_version
            );
            assert!(
                desc.schema_version >= 1,
                "{name} schema_version must be >= 1, got {}",
                desc.schema_version
            );
        }
    }

    /// Describe-version landmarks (each tool's history is in a comment at
    /// its describe_version). Asserting the exact values guards against
    /// accidental unbumped-on-change drift and accidental
    /// bumped-on-no-change drift in equal measure.
    #[test]
    fn test_describe_version_landmarks() {
        let landmarks: &[(&str, u32)] = &[
            ("fasttree", 4),
            ("prodigal", 5),
            ("prodigal-train", 2),
            ("bowtie2-align", 6),
            ("bowtie2-build", 2),
        ];
        let registered = list_tools();
        let cases: Vec<_> = (landmarks.iter())
            .filter(|(name, _)| registered.iter().any(|r| r == name))
            .collect();
        assert_eq!(
            cases.len(),
            registered.len(),
            "a registered tool has no landmark"
        );
        for (name, expected) in cases {
            let desc = describe_tool(name).expect("registered tool must describe");
            assert_eq!(
                desc.describe_version, *expected,
                "{name} describe_version drifted from documented landmark {expected}: \
                 if you intentionally added/renamed/removed a config_param or schema field, \
                 bump describe_version in {name}.rs's describe() and update this assertion"
            );
        }
    }

    /// The serialized JSON form actually contains `describe_version`
    /// (this is what miint sees over the wire). Catches any future
    /// `#[serde(skip)]` accident.
    #[test]
    fn test_describe_version_serializes() {
        for name in list_tools() {
            let desc = describe_tool(&name).unwrap();
            let json = serde_json::to_value(&desc).unwrap();
            assert_eq!(
                json["describe_version"].as_u64(),
                Some(desc.describe_version as u64),
                "{name}"
            );
        }
    }

    #[cfg(feature = "fasttree")]
    #[test]
    fn test_default_create_streaming_context_returns_none() {
        let tools = all_tools();
        let fasttree = tools.iter().find(|t| t.name() == "fasttree").unwrap();
        let result = fasttree.create_streaming_context(&serde_json::json!({}));
        assert!(result.is_ok());
        assert!(result.unwrap().is_none());
    }

    /// A tool without threads starts none, whatever the config.
    #[cfg(feature = "prodigal")]
    #[test]
    fn test_default_threads_is_none() {
        let prodigal = find_tool("prodigal").unwrap();
        assert_eq!(prodigal.threads(&serde_json::json!({"nthreads": 4})), 0);
    }

    #[test]
    fn test_all_registered_tools_have_unique_names() {
        let tools = all_tools();
        let mut names: Vec<String> = tools.iter().map(|t| t.name().to_string()).collect();
        let original_len = names.len();
        names.sort();
        names.dedup();
        assert_eq!(
            names.len(),
            original_len,
            "Duplicate tool names in registry"
        );
    }
}
