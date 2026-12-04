//! The parity cases: each tool through the module, its outputs checked
//! against the oracles its own tests use (the CLI's output, native Linux's).
//! A case is the steps a host takes (instances, files, batches) and a check
//! of what they gave. The tests run each case in-process, through `Module`,
//! natively and under node; with `GB_ABI_CASES` set they also write each
//! case to `$GB_ABI_CASES/<case>/` (`steps.json` and the payloads), which
//! wasm/test/replay.test.mjs replays twice through the module a variant's
//! build writes, into `$GB_ABI_REPLAY/<case>/<1|2>/`.
//! `test_replayed_outputs_pass_their_checks`, which scripts/check-wasm.sh
//! runs after the replay, applies each case's check to both replays, and
//! requires them to be the same where the case is deterministic.

// A build with some tool families leaves the steps and readers only the
// others' cases use unused; the build with every family reports dead code.
#![cfg_attr(
    not(all(feature = "bowtie2", feature = "fasttree", feature = "prodigal")),
    allow(dead_code)
)]

use super::memory::Block;
use super::Module;
use crate::arrow_ipc::{decode_stream, encode_stream};
use crate::test_util::scratch_dir;
use arrow::buffer::Buffer;
use arrow::record_batch::RecordBatch;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;

/// A step a host takes. A file is named by its path in the case's root, a
/// directory of the instance's file system, with no directories of its own
/// (`file`); in a config, `{root}` stands for the root.
enum Step {
    /// A fresh instance, holding a copy of the files the last one holds
    /// under the root (the first step starts on a fresh instance).
    Instance,
    /// Write a file.
    Write { path: String, bytes: Vec<u8> },
    /// A batch of `tool` and `config`, with `input` as its payload.
    Batch {
        tool: &'static str,
        config: Value,
        input: RecordBatch,
    },
    /// Read a file, for the check.
    Read { path: String },
}

/// A case: its steps, and the check of what they gave, which panics on a
/// failure. A deterministic case gives the same replies (but for the time
/// they took), outputs and files every time.
struct Case {
    name: &'static str,
    steps: Vec<Step>,
    check: fn(&Run),
    deterministic: bool,
}

/// A batch's outputs: each one's label and Arrow IPC stream.
type Streams = Vec<(String, Vec<u8>)>;

/// What a case's steps gave: each batch's reply and its outputs, and the
/// files it read, by path.
#[derive(Default)]
struct Run {
    batches: Vec<(Value, Streams)>,
    files: BTreeMap<String, Vec<u8>>,
}

fn batch(tool: &'static str, config: Value, input: RecordBatch) -> Step {
    Step::Batch {
        tool,
        config,
        input,
    }
}

/// A file's path in the root: a file name, which the root holds directly.
fn file(path: impl Into<String>) -> String {
    let path = path.into();
    assert!(!path.contains('/'), "{path}: a file directly in the root");
    path
}

fn write(path: &str, bytes: Vec<u8>) -> Step {
    let path = file(path);
    Step::Write { path, bytes }
}

fn read(path: impl Into<String>) -> Step {
    Step::Read { path: file(path) }
}

impl Case {
    /// The request of a batch of `tool` and `config`, the case's `n`th
    /// batch, with `n` as its batch_id.
    fn request(tool: &str, config: &Value, n: usize) -> Value {
        json!({"batch": {"tool": tool, "config": config, "batch_id": n}})
    }

    /// Write the case to `dir`: `steps.json`, a list of steps (`{"instance":
    /// {}}`, `{"write": {"path", "file"}}`, `{"batch": {"request",
    /// "payload"}}`, `{"read": {"path"}}`), and beside it the files and
    /// payloads they name.
    fn write(&self, dir: &Path) {
        std::fs::create_dir_all(dir).unwrap();
        let mut steps = Vec::new();
        let mut batches = 0;
        for (i, step) in self.steps.iter().enumerate() {
            steps.push(match step {
                Step::Instance => json!({"instance": {}}),
                Step::Write { path, bytes } => {
                    let file = format!("{i}.bin");
                    std::fs::write(dir.join(&file), bytes).unwrap();
                    json!({"write": {"path": path, "file": file}})
                }
                Step::Batch {
                    tool,
                    config,
                    input,
                } => {
                    let payload = format!("{i}.arrows");
                    std::fs::write(dir.join(&payload), stream(input)).unwrap();
                    let request = Case::request(tool, config, batches);
                    batches += 1;
                    json!({"batch": {"request": request, "payload": payload}})
                }
                Step::Read { path } => json!({"read": {"path": path}}),
            });
        }
        let steps = Value::Array(steps).to_string();
        std::fs::write(dir.join("steps.json"), steps).unwrap();
    }

    /// Run the case through `Module`, in this process, with its root in a
    /// scratch directory.
    fn run_in_process(&self) -> Run {
        let dir = scratch_dir();
        let root = dir.path().to_str().unwrap();
        let mut module = Module::new();
        let mut run = Run::default();
        for step in &self.steps {
            match step {
                Step::Instance => module = Module::new(),
                Step::Write { path, bytes } => {
                    std::fs::write(dir.path().join(path), bytes).unwrap()
                }
                Step::Batch {
                    tool,
                    config,
                    input,
                } => {
                    let request = rooted(&Case::request(tool, config, run.batches.len()), root);
                    let bytes = stream(input);
                    let mut payload = Block::alloc(bytes.len()).unwrap();
                    payload.as_mut_slice().copy_from_slice(&bytes);
                    let reply = module.call(request.to_string().as_bytes(), Some(payload));
                    let json: Value = serde_json::from_slice(reply.json()).unwrap();
                    assert_eq!(json["success"], true, "{}: {json}", self.name);
                    let outputs = (reply.outputs.iter())
                        .map(|output| (output.label.clone(), output.stream.clone()))
                        .collect();
                    run.batches.push((json, outputs));
                }
                Step::Read { path } => {
                    let bytes = std::fs::read(dir.path().join(path)).unwrap();
                    run.files.insert(path.clone(), bytes);
                }
            }
        }
        run
    }
}

/// `batch` as an Arrow IPC stream.
fn stream(batch: &RecordBatch) -> Vec<u8> {
    encode_stream(Vec::new(), batch).unwrap()
}

/// `value` with `{root}` in each string replaced by `root`.
fn rooted(value: &Value, root: &str) -> Value {
    match value {
        Value::String(text) => text.replace("{root}", root).into(),
        Value::Array(values) => values.iter().map(|v| rooted(v, root)).collect(),
        Value::Object(fields) => (fields.iter())
            .map(|(k, v)| (k.clone(), rooted(v, root)))
            .collect(),
        other => other.clone(),
    }
}

impl Run {
    /// A replay of `case` that wasm/test/replay.test.mjs wrote to `dir`:
    /// `replies.json`, the batches' replies, with each batch's outputs in
    /// `batch-<n>-<label>.arrows` and each file read in `file-<path>`.
    fn replayed(case: &Case, dir: &Path) -> Self {
        let replies = std::fs::read(dir.join("replies.json"))
            .unwrap_or_else(|e| panic!("{}: no replay in {}: {e}", case.name, dir.display()));
        let replies: Vec<Value> = serde_json::from_slice(&replies).unwrap();
        let mut run = Run::default();
        for (n, reply) in replies.into_iter().enumerate() {
            assert_eq!(reply["success"], true, "{}: {reply}", case.name);
            let outputs = (reply["outputs"].as_array().unwrap().iter())
                .map(|output| {
                    let label = output["label"].as_str().unwrap().to_string();
                    let stream = std::fs::read(dir.join(format!("batch-{n}-{label}.arrows")));
                    (label, stream.unwrap())
                })
                .collect();
            run.batches.push((reply, outputs));
        }
        let batches = (case.steps.iter())
            .filter(|step| matches!(step, Step::Batch { .. }))
            .count();
        assert_eq!(run.batches.len(), batches, "{}: replies", case.name);
        for step in &case.steps {
            if let Step::Read { path } = step {
                let bytes = std::fs::read(dir.join(format!("file-{path}"))).unwrap();
                run.files.insert(path.clone(), bytes);
            }
        }
        run
    }

    /// The `n`th batch's result.
    fn result(&self, n: usize) -> &Value {
        &self.batches[n].0["result"]
    }

    /// The `n`th batch's outputs, each one record batch, decoded; their
    /// labels must be `labels`.
    fn outputs<const N: usize>(&self, n: usize, labels: [&str; N]) -> [RecordBatch; N] {
        let outputs = &self.batches[n].1;
        let found: Vec<&str> = outputs.iter().map(|(label, _)| label.as_str()).collect();
        assert_eq!(found, labels, "batch {n}'s outputs");
        let decoded: Vec<RecordBatch> = (outputs.iter())
            .map(|(label, stream)| {
                let mut batches = decode_stream(Buffer::from_vec(stream.clone())).unwrap();
                assert_eq!(batches.len(), 1, "batch {n}'s output {label}");
                batches.remove(0)
            })
            .collect();
        decoded.try_into().unwrap()
    }

    /// The file read at `path`.
    fn file(&self, path: &str) -> &[u8] {
        &self.files[path]
    }

    /// Where `self` and `other` differ, if they do: a reply (but for the
    /// time a batch took, and where its outputs lie), an output, or a file.
    fn difference(&self, other: &Run) -> Option<String> {
        let reply = |reply: &Value| {
            let mut reply = reply.clone();
            if let Some(result) = reply["result"].as_object_mut() {
                result.remove("elapsed_ms");
            }
            for output in reply["outputs"].as_array_mut().into_iter().flatten() {
                output.as_object_mut().unwrap().remove("ptr");
            }
            reply
        };
        if self.batches.len() != other.batches.len() {
            return Some("the number of batches".into());
        }
        let pairs = self.batches.iter().zip(&other.batches);
        for (n, ((a, a_outputs), (b, b_outputs))) in pairs.enumerate() {
            if reply(a) != reply(b) {
                return Some(format!("batch {n}'s reply: {} and {}", reply(a), reply(b)));
            }
            if a_outputs != b_outputs {
                return Some(format!("batch {n}'s outputs"));
            }
        }
        let paths = self
            .files
            .keys()
            .find(|p| self.files.get(*p) != other.files.get(*p));
        paths.map(|path| format!("the file {path}"))
    }
}

#[cfg(feature = "prodigal")]
mod prodigal {
    use super::*;
    use crate::test_util::{
        anthus_batch, assert_anthus_model, assert_contigs_are_the_clis, assert_genes_are_the_clis,
        gene_coordinates, gff_coordinates, prodigal_truth, PRODIGAL_REF_TRAIN,
        PRODIGAL_REF_TRAIN_SHA256, PRODIGAL_TRAIN_BYTES_MATCH,
    };
    use sha2::Digest;

    /// anthus in metagenomic mode: the CLI's genes and contigs.
    pub fn metagenomic() -> Case {
        Case {
            name: "prodigal-metagenomic",
            steps: vec![batch("prodigal", json!({}), anthus_batch())],
            check: |run| {
                let [genes, contigs] = run.outputs(0, ["genes", "contigs"]);
                let (gff, proteins) = ("ref_meta.gff", "ref_meta.proteins");
                assert_genes_are_the_clis(gff, proteins, run.result(0), &genes);
                assert_contigs_are_the_clis(gff, run.result(0), &contigs);
            },
            deterministic: true,
        }
    }

    /// anthus in single-genome mode, trained on the batch: the CLI's genes
    /// and contigs.
    pub fn single_genome() -> Case {
        let config = json!({"meta_mode": false, "train_on_batch": true});
        Case {
            name: "prodigal-single-genome",
            steps: vec![batch("prodigal", config, anthus_batch())],
            check: |run| {
                let [genes, contigs] = run.outputs(0, ["genes", "contigs"]);
                let (gff, proteins) = ("ref_single.gff", "ref_single.proteins");
                assert_genes_are_the_clis(gff, proteins, run.result(0), &genes);
                assert_contigs_are_the_clis(gff, run.result(0), &contigs);
            },
            deterministic: true,
        }
    }

    /// prodigal-train on anthus writes the CLI's model (`-t`): its bytes,
    /// where training writes the CLI's, and its settings everywhere.
    pub fn train() -> Case {
        let config = json!({"training_path": "{root}/model.bin"});
        Case {
            name: "prodigal-train",
            steps: vec![
                batch("prodigal-train", config, anthus_batch()),
                read("model.bin"),
            ],
            check: |run| {
                let (result, model) = (run.result(0), run.file("model.bin"));
                let reference = std::fs::read(PRODIGAL_REF_TRAIN).unwrap();
                assert_eq!(model.len(), reference.len());
                if PRODIGAL_TRAIN_BYTES_MATCH {
                    assert!(model == reference, "the model differs from ref_train.bin");
                    assert_eq!(result["training_sha256"], PRODIGAL_REF_TRAIN_SHA256);
                }
                let sha256 = format!("{:x}", sha2::Sha256::digest(model));
                assert_eq!(result["training_sha256"], sha256);
                assert_anthus_model(&result["model"]);
                assert_eq!(result["n_sequences"], 22);
            },
            deterministic: true,
        }
    }

    /// Single-genome mode from the CLI's model of anthus, written to the
    /// instance: anthus gives the CLI's genes and contigs (`prodigal -t
    /// ref_train.bin`), and so do its two halves, predicted by the context
    /// the model was loaded into for the first batch.
    pub fn from_a_model() -> Case {
        let config = json!({
            "meta_mode": false,
            "training_path": "{root}/ref_train.bin",
            "training_sha256": PRODIGAL_REF_TRAIN_SHA256,
        });
        let anthus = anthus_batch();
        let bytes = std::fs::read(PRODIGAL_REF_TRAIN).unwrap();
        Case {
            name: "prodigal-from-a-model",
            steps: vec![
                write("ref_train.bin", bytes),
                batch("prodigal", config.clone(), anthus.clone()),
                batch("prodigal", config.clone(), anthus.slice(0, 11)),
                batch("prodigal", config, anthus.slice(11, 11)),
            ],
            check: |run| {
                let [genes, contigs] = run.outputs(0, ["genes", "contigs"]);
                let (gff, proteins) = ("ref_trained.gff", "ref_single.proteins");
                assert_genes_are_the_clis(gff, proteins, run.result(0), &genes);
                assert_contigs_are_the_clis(gff, run.result(0), &contigs);
                let halves: Vec<_> = (1..3)
                    .flat_map(|n| gene_coordinates(&run.outputs(n, ["genes", "contigs"])[0]))
                    .collect();
                assert_eq!(halves, gff_coordinates(&prodigal_truth(gff)));
            },
            deterministic: true,
        }
    }
}

#[cfg(feature = "fasttree")]
mod fasttree {
    use super::*;
    use crate::test_util::{
        alignment_batch, assert_simulated_tree, canonical_newick, extracted_16s_phylip,
        parse_interleaved_phylip, simulated_alignment, subset_alignment, tree_newick,
        FASTTREE_16S_50_NEWICK,
    };

    /// The first 50 sequences of 16S.1.p give native FastTree's tree.
    pub fn sixteen_s() -> Case {
        let alignment = subset_alignment(&parse_interleaved_phylip(&extracted_16s_phylip()), 50);
        let config = json!({"seq_type": "nucleotide", "seed": 12345});
        Case {
            name: "fasttree-16s",
            steps: vec![batch("fasttree", config, alignment_batch(&alignment))],
            check: |run| {
                let [tree] = run.outputs(0, ["tree"]);
                let expected = canonical_newick(FASTTREE_16S_50_NEWICK);
                assert_eq!(tree_newick(&tree), expected);
            },
            deterministic: true,
        }
    }

    /// The simulated alignment gives native Linux's tree.
    pub fn simulated() -> Case {
        let alignment = alignment_batch(&simulated_alignment(60, 600));
        Case {
            name: "fasttree-simulated",
            steps: vec![batch("fasttree", json!({}), alignment)],
            check: |run| {
                let [tree] = run.outputs(0, ["tree"]);
                let log_lk = run.result(0)["stats"]["log_likelihood"].as_f64();
                assert_simulated_tree(&tree_newick(&tree), log_lk.unwrap());
            },
            deterministic: true,
        }
    }
}

#[cfg(feature = "bowtie2")]
mod bowtie2 {
    use super::*;
    use crate::test_util::{
        assert_rows, assert_simulated_index, reference_batch, rows_tsv, simulated_reads,
        simulated_reads_batches, simulated_reference, SIMULATED_INDEX_SHA256, SIMULATED_ROWS,
    };

    /// bowtie2-build indexes the simulated reference; a fresh instance,
    /// given a copy of the index, aligns the simulated reads at `nthreads`,
    /// the single-end batch, then the paired.
    fn steps(nthreads: i64) -> Vec<Step> {
        let reference = simulated_reference();
        let [single, paired] = simulated_reads_batches(&simulated_reads(&reference));
        let index = json!({"index_path": "{root}/simulated"});
        let align = json!({"index_path": "{root}/simulated", "nthreads": nthreads});
        let mut steps = vec![batch("bowtie2-build", index, reference_batch(&reference))];
        let files = SIMULATED_INDEX_SHA256.iter().map(|(suffix, _)| suffix);
        steps.extend(files.map(|suffix| read(format!("simulated{suffix}"))));
        steps.extend([
            Step::Instance,
            batch("bowtie2-align", align.clone(), single),
            batch("bowtie2-align", align, paired),
        ]);
        steps
    }

    /// The rows the run's two alignment batches gave.
    fn rows(run: &Run) -> String {
        let [single] = run.outputs(1, ["alignments"]);
        let [paired] = run.outputs(2, ["alignments"]);
        rows_tsv(&[single, paired])
    }

    /// The index is native Linux's, file by file.
    fn assert_index(run: &Run) {
        let files: Vec<(&str, Vec<u8>)> = (SIMULATED_INDEX_SHA256.iter())
            .map(|&(suffix, _)| (suffix, run.file(&format!("simulated{suffix}")).to_vec()))
            .collect();
        assert_simulated_index(&files);
    }

    /// At one thread, the index and the rows are native Linux's.
    pub fn one_thread() -> Case {
        Case {
            name: "bowtie2",
            steps: steps(1),
            check: |run| {
                assert_index(run);
                assert_rows(&rows(run), SIMULATED_ROWS, "parity-bowtie2.tsv");
            },
            deterministic: true,
        }
    }

    /// At two threads, the rows are the ones one thread gives, in the order
    /// the threads finish them.
    #[cfg(any(not(target_os = "emscripten"), target_feature = "atomics"))]
    pub fn two_threads() -> Case {
        use crate::test_util::sorted_rows;
        Case {
            name: "bowtie2-two-threads",
            steps: steps(2),
            check: |run| {
                assert_index(run);
                let name = "parity-bowtie2-two-threads.tsv";
                assert_rows(&sorted_rows(&rows(run)), &sorted_rows(SIMULATED_ROWS), name);
            },
            deterministic: false,
        }
    }
}

/// The cases of this build's tools.
fn cases() -> Vec<Case> {
    let mut cases = Vec::new();
    #[cfg(feature = "prodigal")]
    cases.extend([
        prodigal::metagenomic(),
        prodigal::single_genome(),
        prodigal::train(),
        prodigal::from_a_model(),
    ]);
    #[cfg(feature = "fasttree")]
    cases.extend([fasttree::sixteen_s(), fasttree::simulated()]);
    #[cfg(feature = "bowtie2")]
    cases.extend([bowtie2::one_thread()]);
    #[cfg(all(
        feature = "bowtie2",
        any(not(target_os = "emscripten"), target_feature = "atomics")
    ))]
    cases.extend([bowtie2::two_threads()]);
    cases
}

/// Check each case, with `check`, which panics on a failure; panic naming
/// the cases that failed, once every case has been checked.
fn check_each(check: impl Fn(&Case)) {
    let failed: Vec<&str> = (cases().iter())
        .filter(|case| catch_unwind(AssertUnwindSafe(|| check(case))).is_err())
        .map(|case| case.name)
        .collect();
    assert!(
        failed.is_empty(),
        "cases that failed their checks: {failed:?}"
    );
}

mod tests {
    use super::*;

    /// Every case passes its check run in-process; with `GB_ABI_CASES` set,
    /// each is written there for the replay.
    #[test]
    fn test_the_cases_pass_their_checks_in_process() {
        let dir = std::env::var("GB_ABI_CASES").ok();
        check_each(|case| {
            if let Some(dir) = &dir {
                case.write(&Path::new(dir).join(case.name));
            }
            (case.check)(&case.run_in_process());
        });
    }

    /// Both replays of every case pass its check, and are the same where
    /// the case is deterministic. Run by scripts/check-wasm.sh after
    /// wasm/test/replay.test.mjs, with `GB_ABI_REPLAY` set.
    #[test]
    #[ignore = "scripts/check-wasm.sh runs it on the replays"]
    fn test_replayed_outputs_pass_their_checks() {
        let replay = std::env::var("GB_ABI_REPLAY")
            .expect("GB_ABI_REPLAY: the directory wasm/test/replay.test.mjs replays the cases to");
        check_each(|case| {
            let dir = Path::new(&replay).join(case.name);
            let runs = ["1", "2"].map(|n| Run::replayed(case, &dir.join(n)));
            for run in &runs {
                (case.check)(run);
            }
            if case.deterministic {
                if let Some(difference) = runs[0].difference(&runs[1]) {
                    panic!("{}: the replays differ: {difference}", case.name);
                }
            }
        });
    }
}
