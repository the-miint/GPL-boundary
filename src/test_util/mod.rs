//! Shared test utilities: checks on the tools' outputs, a scratch directory
//! and a random number generator for simulated data, runners that panic (for
//! the tests of what a front end does then); each family's fixtures
//! (`bowtie2`, `prodigal`, `fasttree`), re-exported here in a build with that
//! family; and (`shm`) helpers for tests on shared memory.
//!
//! `shm` writes its segments with arrow's own `StreamWriter`, not through
//! `arrow_ipc`, so the production read path is tested on data it did not
//! write.

// A build with some tool families leaves the helpers only the others use
// unused; the build with every family is the one that reports dead code.
#![cfg_attr(
    not(all(feature = "bowtie2", feature = "fasttree", feature = "prodigal")),
    allow(dead_code)
)]

use crate::tools::{GplTool, ToolDescription, ToolOutput};
use arrow::array::Array;
use arrow::record_batch::RecordBatch;

#[cfg(feature = "bowtie2")]
mod bowtie2;
#[cfg(feature = "fasttree")]
mod fasttree;
#[cfg(feature = "prodigal")]
mod prodigal;
#[cfg(not(target_os = "emscripten"))]
pub mod shm;

#[cfg(feature = "bowtie2")]
pub use bowtie2::*;
#[cfg(feature = "fasttree")]
pub use fasttree::*;
#[cfg(feature = "prodigal")]
pub use prodigal::*;

/// A tool output's result and its record batches, whose labels must be
/// `labels`, in order.
pub fn outputs_of<const N: usize>(
    output: ToolOutput,
    labels: [&str; N],
) -> (serde_json::Value, [RecordBatch; N]) {
    let ToolOutput { outputs, result } = output;
    let (found, batches): (Vec<&str>, Vec<RecordBatch>) = outputs.into_iter().unzip();
    assert_eq!(found, labels);
    (result, <[RecordBatch; N]>::try_from(batches).unwrap())
}

/// Check a tool's output against its description: the output labels, in
/// order, and each output's columns (name, Arrow type, nullability).
pub fn assert_outputs_described(desc: &ToolDescription, output: &ToolOutput) {
    let labels: Vec<&str> = output.outputs.iter().map(|(label, _)| *label).collect();
    let described: Vec<&str> = desc.outputs.iter().map(|o| o.label).collect();
    assert_eq!(labels, described, "{}: output labels", desc.name);
    for ((label, batch), described) in output.outputs.iter().zip(&desc.outputs) {
        let columns: Vec<_> = (batch.schema().fields().iter())
            .map(|f| (f.name().clone(), f.data_type().to_string(), f.is_nullable()))
            .collect();
        let listed: Vec<_> = (described.schema.iter())
            .map(|f| (f.name.to_string(), f.arrow_type.to_string(), f.nullable))
            .collect();
        assert_eq!(columns, listed, "{}: output {label}", desc.name);
    }
}

/// A way of running a tool with a config: `execute`
/// (`execute_on_refused_input`), or opening its streaming context.
pub type ConfigRoute<'a> = &'a dyn Fn(&serde_json::Value) -> Result<(), String>;

/// A batch of one column, `n`: the integers `0..rows`.
pub fn numbers(rows: i64) -> RecordBatch {
    let column = std::sync::Arc::new(arrow::array::Int64Array::from_iter_values(0..rows));
    RecordBatch::try_from_iter([("n", column as arrow::array::ArrayRef)]).unwrap()
}

/// `tool`'s `execute` as a route of `assert_config_strict`, on a batch
/// every tool refuses to read (`numbers(1)`), so that a tool that read its
/// input before its config would refuse the input, not the config.
pub fn execute_on_refused_input(
    tool: &dyn GplTool,
) -> impl Fn(&serde_json::Value) -> Result<(), String> + '_ {
    move |config| tool.execute(config, vec![numbers(1)]).map(|_| ())
}

/// Check that a tool parses its config strictly, and before its input, on
/// each route in `routes` (`execute_on_refused_input`, or opening a
/// streaming context, which reads no input): every knob its description
/// lists refuses a value of another JSON type, naming the knob; so does an
/// unknown knob, and a config that is not an object. `base` is a config the
/// rest of each case starts from (a required knob, for one).
pub fn assert_config_strict(
    desc: &ToolDescription,
    base: serde_json::Value,
    routes: &[ConfigRoute],
) {
    use serde_json::json;
    let mut cases = Vec::new();
    for param in &desc.config_params {
        let wrong = match param.param_type {
            "boolean" => vec![json!("true"), json!(1)],
            "integer" => vec![json!("1"), json!(1.5), json!(true)],
            "number" | "float" => vec![json!("1"), json!(true)],
            "string" => vec![json!(1), json!(true)],
            "array" => vec![json!("x"), json!(1)],
            other => panic!("{}: no wrong values for type {other:?}", param.name),
        };
        for value in wrong {
            let mut config = base.clone();
            config[param.name] = value;
            cases.push((config, format!("{} must be", param.name)));
        }
    }
    let mut unknown = base.clone();
    unknown["no_such_knob"] = json!(1);
    cases.push((unknown, "unknown config knob \"no_such_knob\"".to_string()));
    cases.push((json!(["seed"]), "config must be a JSON object".to_string()));

    for (route, run) in routes.iter().enumerate() {
        for (config, wanted) in &cases {
            match run(config) {
                Ok(()) => panic!("{} route {route}: {config} accepted", desc.name),
                Err(err) => assert!(
                    err.contains(wanted.as_str()),
                    "{} route {route}: {config}: wanted {wanted:?}, got {err:?}",
                    desc.name
                ),
            }
        }
    }
}

/// A streaming context whose every batch panics.
pub struct PanickingContext;

impl crate::tools::StreamingContext for PanickingContext {
    fn run_batch(&mut self, _input: Vec<RecordBatch>) -> Result<ToolOutput, String> {
        panic!("the test context panics");
    }
}

/// A tool that panics when its batch's config asks it to.
pub struct PanicsOnRequest;

impl crate::tools::GplTool for PanicsOnRequest {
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

/// A column of an output batch, by name.
pub fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> &'a T {
    let col = batch
        .column_by_name(name)
        .unwrap_or_else(|| panic!("{name}"));
    col.as_any().downcast_ref::<T>().unwrap()
}

/// A fresh directory under target/ (not the shared /tmp), removed on drop.
pub fn scratch_dir() -> tempfile::TempDir {
    let base = concat!(env!("CARGO_MANIFEST_DIR"), "/target/test-scratch");
    std::fs::create_dir_all(base).unwrap();
    tempfile::tempdir_in(base).unwrap()
}

/// Batches as tab-separated text: a header of their column names, then a
/// line per row, `NULL` for a null.
pub fn rows_tsv(batches: &[RecordBatch]) -> String {
    use arrow::util::display::{ArrayFormatter, FormatOptions};
    let options = FormatOptions::default().with_null("NULL");
    let schema = batches[0].schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let mut tsv = names.join("\t") + "\n";
    for batch in batches {
        assert_eq!(batch.schema(), schema);
        let columns: Vec<ArrayFormatter> = (batch.columns().iter())
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            let fields: Vec<String> = columns.iter().map(|c| c.value(row).to_string()).collect();
            tsv += &(fields.join("\t") + "\n");
        }
    }
    tsv
}

/// Rows as `rows_tsv` writes them, the header first and the rows sorted.
pub fn sorted_rows(tsv: &str) -> String {
    let mut lines = tsv.lines();
    let header = lines.next().unwrap_or_default();
    let mut rows: Vec<&str> = lines.collect();
    rows.sort_unstable();
    std::iter::once(header)
        .chain(rows)
        .map(|line| format!("{line}\n"))
        .collect()
}

/// Panic at the first line where `actual` differs from `expected`,
/// after writing `actual` to `target/test-scratch/<name>`.
pub fn assert_rows(actual: &str, expected: &str, name: &str) {
    if actual == expected {
        return;
    }
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/target/test-scratch");
    std::fs::create_dir_all(dir).unwrap();
    let path = format!("{dir}/{name}");
    std::fs::write(&path, actual).unwrap();
    let (line, (got, want)) = (actual.lines().zip(expected.lines()).enumerate())
        .find(|(_, (got, want))| got != want)
        .unwrap_or((0, ("(a line count differs)", "")));
    panic!(
        "line {}: got\n{got}\nexpected\n{want}\nall rows: {path}",
        line + 1
    );
}

/// xorshift64 (shifts 13, 7, 17) from a fixed state: simulated test data
/// that is the same on every target.
pub struct XorShift64(pub u64);

impl XorShift64 {
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    /// A base drawn from ACGT.
    pub fn base(&mut self) -> u8 {
        b"ACGT"[(self.next() & 3) as usize]
    }
}
