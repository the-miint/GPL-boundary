//! Fixtures for the bowtie2 tests: a simulated reference, an index of it
//! built by `bowtie2-build`, and reads simulated from it.

use super::XorShift64;
use crate::tools::bowtie2_build::Bowtie2BuildTool;
use crate::tools::GplTool;
use arrow::array::StringArray;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use std::path::Path;
use std::sync::Arc;

const BASES: &[u8; 4] = b"ACGT";

fn random_bases(rng: &mut XorShift64, n: usize) -> Vec<u8> {
    (0..n).map(|_| BASES[(rng.next() & 3) as usize]).collect()
}

fn reverse_complement(seq: &[u8]) -> Vec<u8> {
    let complement = |b: &u8| match b {
        b'A' => b'T',
        b'C' => b'G',
        b'G' => b'C',
        b'T' => b'A',
        other => *other,
    };
    seq.iter().rev().map(complement).collect()
}

/// A simulated reference: random sequences `chr1` (8000 bases, with 60 `N`s
/// from 2000), `chr2` (5000) and `chr3` (3000).
pub fn simulated_reference() -> Vec<(String, String)> {
    let mut rng = XorShift64(0x9E37_79B9_7F4A_7C15);
    let mut reference = Vec::new();
    for (name, len) in [("chr1", 8000), ("chr2", 5000), ("chr3", 3000)] {
        let mut seq = random_bases(&mut rng, len);
        if name == "chr1" {
            seq[2000..2060].fill(b'N');
        }
        reference.push((name.to_string(), String::from_utf8(seq).unwrap()));
    }
    reference
}

/// Build the index of `reference` with `bowtie2-build` at its defaults,
/// under `dir`; returns the index basename.
pub fn build_index(reference: &[(String, String)], dir: &Path) -> String {
    let schema = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("sequence", DataType::Utf8, false),
    ]));
    let names: Vec<&str> = reference.iter().map(|(n, _)| n.as_str()).collect();
    let seqs: Vec<&str> = reference.iter().map(|(_, s)| s.as_str()).collect();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(names)),
            Arc::new(StringArray::from(seqs)),
        ],
    )
    .unwrap();
    let index = dir.join("simulated").to_string_lossy().into_owned();
    Bowtie2BuildTool
        .execute(&serde_json::json!({"index_path": index}), vec![batch])
        .expect("bowtie2-build of the simulated reference");
    index
}

/// A read's bases and its Phred+33 qualities.
pub struct Read {
    pub seq: String,
    pub qual: String,
}

/// Reads simulated from a reference: `se0`..`se25` single-end, `pe0`..`pe12`
/// pairs.
pub struct SimulatedReads {
    pub single: Vec<(String, Read)>,
    pub paired: Vec<(String, Read, Read)>,
}

/// `bases` as a sequencer might read them: each base redrawn from ACGT with
/// probability 1/50, one base deleted from a quarter of the reads and one
/// inserted into another quarter, and qualities from `#` to `J`.
fn sequenced(rng: &mut XorShift64, bases: &[u8]) -> Read {
    let mut seq: Vec<u8> = bases
        .iter()
        .map(|&b| {
            if rng.next().is_multiple_of(50) {
                BASES[(rng.next() & 3) as usize]
            } else {
                b
            }
        })
        .collect();
    let at = 10 + (rng.next() % (seq.len() as u64 - 20)) as usize;
    match rng.next() % 4 {
        0 => {
            seq.remove(at);
        }
        1 => seq.insert(at, BASES[(rng.next() & 3) as usize]),
        _ => {}
    }
    let qual: Vec<u8> = (0..seq.len())
        .map(|_| b'#' + (rng.next() % 40) as u8)
        .collect();
    Read {
        seq: String::from_utf8(seq).unwrap(),
        qual: String::from_utf8(qual).unwrap(),
    }
}

/// Reads from `reference`: 24 single-end reads of 100 bases from random
/// places on either strand and 2 from nowhere in it; 12 pairs of 75-base
/// mates from fragments of 250 to 349 bases, and one pair whose second mate
/// is from nowhere.
pub fn simulated_reads(reference: &[(String, String)]) -> SimulatedReads {
    let mut rng = XorShift64(0xD1B5_4A32_D192_ED03);
    let pick = |rng: &mut XorShift64, len: usize| {
        let (_, chrom) = &reference[(rng.next() % reference.len() as u64) as usize];
        let start = (rng.next() % (chrom.len() - len) as u64) as usize;
        chrom.as_bytes()[start..start + len].to_vec()
    };

    let mut single = Vec::new();
    for i in 0..26 {
        let mut bases = if i < 24 {
            pick(&mut rng, 100)
        } else {
            random_bases(&mut rng, 100)
        };
        if rng.next() & 1 == 1 {
            bases = reverse_complement(&bases);
        }
        single.push((format!("se{i}"), sequenced(&mut rng, &bases)));
    }

    let mut paired = Vec::new();
    for i in 0..13 {
        let len = 250 + (rng.next() % 100) as usize;
        let mut fragment = pick(&mut rng, len);
        if rng.next() & 1 == 1 {
            fragment = reverse_complement(&fragment);
        }
        let mate1 = sequenced(&mut rng, &fragment[..75]);
        let mate2_bases = if i < 12 {
            reverse_complement(&fragment[len - 75..])
        } else {
            random_bases(&mut rng, 75)
        };
        let mate2 = sequenced(&mut rng, &mate2_bases);
        paired.push((format!("pe{i}"), mate1, mate2));
    }
    SimulatedReads { single, paired }
}
