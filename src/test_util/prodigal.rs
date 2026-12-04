//! Fixtures and checks for the prodigal and prodigal-train tests: the
//! fork's anthus input, its CLI ground truth and model, and readers of
//! prodigal's outputs.

use super::{column, outputs_of};
use crate::tools::ToolOutput;
use arrow::array::{Array, BooleanArray, Float64Array, Int32Array, StringArray};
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

/// Whether prodigal-train writes the CLI's bytes: macOS training writes
/// different bytes, with the same settings and genes (seen on ARM64, and
/// Intel macOS is unchecked: ext/prodigal/docs/testing.md).
pub const PRODIGAL_TRAIN_BYTES_MATCH: bool = !cfg!(target_os = "macos");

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

/// Assert that prodigal's genes on anthus, and the gene count in its
/// `result`, are the CLI's in `gff` and `proteins` (files of the fork's
/// ground truth), column by column: each GFF CDS line (ID =
/// <seqnum>_<gene_index>, the place, partial, start_type, the RBS motif and
/// spacer, NULL where the CLI prints "None", gc_cont, and the scores,
/// score= being cscore + sscore), and its protein (the -a record).
pub fn assert_genes_are_the_clis(
    gff: &str,
    proteins: &str,
    result: &serde_json::Value,
    genes: &RecordBatch,
) {
    const START_TYPES: [&str; 4] = ["ATG", "GTG", "TTG", "Edge"];
    // (column, GFF attribute, the CLI's printed precision)
    const VALUES: [(&str, &str, f64); 8] = [
        ("score", "score", 0.005),
        ("cscore", "cscore", 0.005),
        ("sscore", "sscore", 0.005),
        ("rscore", "rscore", 0.005),
        ("uscore", "uscore", 0.005),
        ("tscore", "tscore", 0.005),
        ("confidence", "conf", 0.005),
        ("gc_cont", "gc_cont", 0.0005),
    ];
    let expected = gff_genes(&prodigal_truth(gff));
    assert_eq!(result["n_genes"], expected.len(), "{gff}");
    let proteins = fasta_records(&prodigal_truth(proteins));
    assert_eq!(genes.num_rows(), expected.len(), "{gff}");
    assert_eq!(proteins.len(), expected.len(), "{gff}");

    let int = |name| column::<Int32Array>(genes, name).values();
    let flag = |name, i| column::<BooleanArray>(genes, name).value(i);
    let float = |name| column::<Float64Array>(genes, name).values();
    let text = |name| column::<StringArray>(genes, name);
    let mut nulls = 0;
    for (i, (gene, (_, letters))) in expected.iter().zip(&proteins).enumerate() {
        let at = format!("{gff} gene {i}");
        let attr = |name: &str| gene.attributes[name].as_str();
        let id = format!("{}_{}", int("seq_index")[i], int("gene_index")[i]);
        assert_eq!(id, attr("ID"), "{at}");
        assert_eq!(text("seq_name").value(i), gene.seq_name, "{at}");
        let place = (int("begin")[i], int("end")[i], int("strand")[i]);
        assert_eq!(place, (gene.begin, gene.end, gene.strand), "{at}");
        let partial = ["partial_left", "partial_right"].map(|p| u8::from(flag(p, i)));
        assert_eq!(
            format!("{}{}", partial[0], partial[1]),
            attr("partial"),
            "{at}"
        );
        let start_type = START_TYPES[int("start_type")[i] as usize];
        assert_eq!(start_type, attr("start_type"), "{at}");
        for (name, attribute, precision) in VALUES {
            let cli: f64 = attr(attribute).parse().unwrap();
            let diff = (float(name)[i] - cli).abs();
            assert!(diff <= precision + 1e-9, "{at} {name}: {diff}");
        }
        for name in ["rbs_motif", "rbs_spacer"] {
            let col = text(name);
            let ours = (!col.is_null(i)).then(|| col.value(i));
            let cli = Some(attr(name)).filter(|&v| v != "None");
            assert_eq!(ours, cli, "{at} {name}");
            nulls += usize::from(col.is_null(i));
        }
        assert_eq!(text("protein").value(i), letters, "{at}");
    }
    assert!(nulls > 0, "{gff}: no \"None\" to check");
}

/// Assert that prodigal's contigs on anthus are the CLI's in `gff` (a file
/// of the fork's ground truth): one row per input contig, in order, with
/// the CLI's sequence and model data (its GFF header lines), the genes the
/// contig has, and the sequence's GC; in single-genome mode, the model's GC
/// is `result`'s.
pub fn assert_contigs_are_the_clis(gff: &str, result: &serde_json::Value, contigs: &RecordBatch) {
    let input = anthus();
    let truth = prodigal_truth(gff);
    let (expected, genes) = (gff_sequences(&truth), gff_genes(&truth));
    assert_eq!(contigs.num_rows(), expected.len(), "{gff}");

    let int = |name| column::<Int32Array>(contigs, name);
    let names = column::<StringArray>(contigs, "seq_name");
    let gc = column::<Float64Array>(contigs, "gc_content");
    let model_gc = column::<Float64Array>(contigs, "model_gc_content");
    let uses_sd = column::<BooleanArray>(contigs, "uses_sd");
    let (bin, desc) = (
        int("meta_bin"),
        column::<StringArray>(contigs, "model_desc"),
    );
    let mut rounded_otherwise = 0;
    for (i, cli) in expected.iter().enumerate() {
        let at = format!("{gff} contig {i}");
        let model_percent = model_gc.value(i) * 100.0;
        assert_eq!(int("seq_index").value(i).to_string(), cli["seqnum"], "{at}");
        // anthus_aco.fas has CRLF lines; the CLI keeps the CR
        assert_eq!(names.value(i), cli["seqhdr"].trim_end(), "{at}");
        assert_eq!(int("length").value(i).to_string(), cli["seqlen"], "{at}");
        let table = int("translation_table").value(i).to_string();
        assert_eq!(table, cli["transl_table"], "{at}");
        assert_eq!(uses_sd.value(i), cli["uses_sd"] == "1", "{at}");
        let n_genes = genes
            .iter()
            .filter(|g| g.seq_name == names.value(i))
            .count();
        assert_eq!(int("n_genes").value(i) as usize, n_genes, "{at}");
        if cli["run_type"] == "Metagenomic" {
            assert_eq!(desc.value(i), cli["model"], "{at}");
            let number = cli["model"].split('|').next().unwrap();
            assert_eq!(bin.value(i).to_string(), number, "{at}");
            let desc_gc = cli["model"].split('|').nth(3).unwrap();
            rounded_otherwise += usize::from(desc_gc != format!("{model_percent:.1}"));
        } else {
            assert!(bin.is_null(i) && desc.is_null(i), "{at}");
            let model = result["model"]["gc_content"].as_f64();
            assert_eq!(Some(model_gc.value(i)), model, "{at}");
        }
        // The model's GC, as the CLI prints it
        assert_eq!(format!("{model_percent:.2}"), cli["gc_cont"], "{at}");
        // The sequence's GC, which the GFF doesn't have
        let seq = input[i].1.as_bytes();
        let n_gc = seq.iter().filter(|b| b"GCgc".contains(b)).count();
        let want = n_gc as f64 / seq.len() as f64;
        assert!((gc.value(i) - want).abs() < 1e-12, "{at}");
    }
    // model_desc's GC is rounded otherwise in bins 17, 38, 47 and 49:
    // anthus has bin 49, so model_gc_content isn't read from it
    if expected[0]["run_type"] == "Metagenomic" {
        assert!(rounded_otherwise > 0, "{gff}: no bin to tell them apart");
    }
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
