//! Fixtures and checks for the prodigal and prodigal-train tests: the
//! fork's anthus input, its CLI ground truth and model, and readers of
//! prodigal's outputs.

use super::{column, outputs_of};
use crate::tools::ToolOutput;
use arrow::array::{Int32Array, StringArray};
use arrow::record_batch::RecordBatch;
use std::collections::HashMap;

/// The records of a FASTA text: (header line, sequence without line
/// breaks).
pub fn fasta_records(fasta: &str) -> Vec<(String, String)> {
    fasta
        .split('>')
        .skip(1)
        .map(|record| {
            let (header, seq) = record.split_once('\n').unwrap();
            (header.trim().to_string(), seq.split_whitespace().collect())
        })
        .collect()
}

/// The Prodigal fork's ground-truth input, ext/prodigal/anthus_aco.fas (22
/// contigs of 960 bp): (name, sequence).
pub fn anthus() -> Vec<(String, String)> {
    fasta_records(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/ext/prodigal/anthus_aco.fas"
    )))
}

/// (name, sequence) contigs as one prodigal input batch.
pub fn contigs_batch(contigs: &[(String, String)]) -> RecordBatch {
    let (names, seqs): (Vec<&str>, Vec<&str>) = contigs
        .iter()
        .map(|(name, seq)| (name.as_str(), seq.as_str()))
        .unzip();
    prodigal_batch(&names, &seqs)
}

/// anthus as one prodigal input batch.
pub fn anthus_batch() -> RecordBatch {
    contigs_batch(&anthus())
}

/// A file of the fork's testdata/ground_truth (the CLI's output on anthus).
pub fn prodigal_truth(file: &str) -> String {
    let dir = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/ext/prodigal/testdata/ground_truth"
    );
    std::fs::read_to_string(format!("{dir}/{file}")).unwrap()
}

/// The fork's model of anthus (`prodigal -t ref_train.bin`), and its
/// SHA-256 (sha256sum).
pub const PRODIGAL_REF_TRAIN: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/ext/prodigal/testdata/ground_truth/ref_train.bin"
);
pub const PRODIGAL_REF_TRAIN_SHA256: &str =
    "fffe0cd8e9cb2fd3f53a7bfe72a9f734482d0c96df32baef9a0e9bd4b346d7d9";

/// A prodigal input batch.
pub fn prodigal_batch(names: &[&str], sequences: &[&str]) -> RecordBatch {
    let columns: Vec<arrow::array::ArrayRef> = vec![
        std::sync::Arc::new(StringArray::from(names.to_vec())),
        std::sync::Arc::new(StringArray::from(sequences.to_vec())),
    ];
    let schema = std::sync::Arc::new(crate::tools::prodigal::input_schema());
    RecordBatch::try_new(schema, columns).unwrap()
}

/// Assert a result's `model` is the CLI's model of anthus, as its GFF
/// reports it (Model Data), with the default start weight.
pub fn assert_anthus_model(model: &serde_json::Value) {
    let cli = &gff_sequences(&prodigal_truth("ref_trained.gff"))[0];
    let table = model["translation_table"].to_string();
    assert_eq!(table, cli["transl_table"], "{model}");
    assert_eq!(model["uses_sd"], cli["uses_sd"] == "1", "{model}");
    let gc = model["gc_content"].as_f64().unwrap() * 100.0;
    assert_eq!(format!("{gc:.2}"), cli["gc_cont"], "{model}");
    assert_eq!(model["start_weight"], 4.35, "{model}");
}

/// A prodigal prediction: its result JSON and its two outputs.
#[derive(Debug)]
pub struct Prediction {
    pub result: serde_json::Value,
    pub genes: RecordBatch,
    pub contigs: RecordBatch,
}

/// A prodigal call's result and outputs, genes then contigs (their labels
/// checked), or its error.
pub fn prediction_of(output: Result<ToolOutput, String>) -> Result<Prediction, String> {
    let (result, [genes, contigs]) = outputs_of(output?, ["genes", "contigs"]);
    Ok(Prediction {
        result,
        genes,
        contigs,
    })
}

/// (seq_name, begin, end, strand) of every gene in prodigal's output.
pub fn gene_coordinates(genes: &RecordBatch) -> Vec<(String, i32, i32, i32)> {
    let names = column::<StringArray>(genes, "seq_name");
    let int = |name| column::<Int32Array>(genes, name);
    let (begin, end, strand) = (int("begin"), int("end"), int("strand"));
    (0..genes.num_rows())
        .map(|i| {
            let name = names.value(i).to_string();
            (name, begin.value(i), end.value(i), strand.value(i))
        })
        .collect()
}

/// A CDS line of a ground-truth GFF: its sequence, coordinates and
/// attributes (ID, partial, ..., rbs_motif, ..., score, ...).
pub struct GffGene {
    pub seq_name: String,
    pub begin: i32,
    pub end: i32,
    pub strand: i32,
    pub attributes: HashMap<String, String>,
}

/// `k=v;k=v;` pairs, quotes removed.
fn gff_pairs(text: &str) -> impl Iterator<Item = (String, String)> + '_ {
    text.split(';').filter_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        Some((k.to_string(), v.trim_matches('"').to_string()))
    })
}

/// Every CDS line of a GFF file of the fork's testdata/ground_truth.
pub fn gff_genes(gff: &str) -> Vec<GffGene> {
    gff.lines()
        .filter(|l| !l.starts_with('#'))
        .map(|l| {
            let f: Vec<&str> = l.split('\t').collect();
            GffGene {
                seq_name: f[0].to_string(),
                begin: f[3].parse().unwrap(),
                end: f[4].parse().unwrap(),
                strand: if f[6] == "+" { 1 } else { -1 },
                attributes: gff_pairs(f[8]).collect(),
            }
        })
        .collect()
}

/// (seq_name, begin, end, strand) of every gene in a GFF file of the fork's
/// testdata/ground_truth.
pub fn gff_coordinates(gff: &str) -> Vec<(String, i32, i32, i32)> {
    let genes = gff_genes(gff).into_iter();
    genes
        .map(|g| (g.seq_name, g.begin, g.end, g.strand))
        .collect()
}

/// Each sequence's header lines in a ground-truth GFF ("# Sequence Data"
/// and "# Model Data"): seqnum, seqlen, seqhdr, run_type, model, gc_cont,
/// transl_table, uses_sd, ...
pub fn gff_sequences(gff: &str) -> Vec<HashMap<String, String>> {
    let mut sequences: Vec<HashMap<String, String>> = Vec::new();
    for line in gff.lines() {
        if let Some(data) = line.strip_prefix("# Sequence Data: ") {
            sequences.push(gff_pairs(data).collect());
        } else if let Some(data) = line.strip_prefix("# Model Data: ") {
            sequences.last_mut().unwrap().extend(gff_pairs(data));
        }
    }
    sequences
}
