//! Shared test utilities: checks on the tools' outputs, a scratch directory
//! and a random number generator for simulated data; each family's fixtures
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

use crate::tools::{ToolDescription, ToolOutput};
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
