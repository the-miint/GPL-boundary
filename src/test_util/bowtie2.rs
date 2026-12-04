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

fn random_bases(rng: &mut XorShift64, n: usize) -> Vec<u8> {
    (0..n).map(|_| rng.base()).collect()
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

/// bowtie2-build's input: `reference`'s (name, sequence) pairs.
pub fn reference_batch(reference: &[(String, String)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("sequence", DataType::Utf8, false),
    ]));
    let names: Vec<&str> = reference.iter().map(|(n, _)| n.as_str()).collect();
    let seqs: Vec<&str> = reference.iter().map(|(_, s)| s.as_str()).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(names)),
            Arc::new(StringArray::from(seqs)),
        ],
    )
    .unwrap()
}

/// Build the index of `reference` with `bowtie2-build` at its defaults,
/// under `dir`; returns the index basename (`<dir>/simulated`).
pub fn build_index(reference: &[(String, String)], dir: &Path) -> String {
    let index = dir.join("simulated").to_string_lossy().into_owned();
    Bowtie2BuildTool
        .execute(
            &serde_json::json!({"index_path": index}),
            vec![reference_batch(reference)],
        )
        .expect("bowtie2-build of the simulated reference");
    index
}

/// The files of the simulated reference's index (`build_index`), by suffix,
/// with each one's SHA-256: native Linux's, on every target. After a
/// bowtie2 bump that changes them, the failure prints the hashes x86-64
/// Linux gives; an index holds no floating point, so a difference between
/// targets is a bug, not a tolerance.
pub const SIMULATED_INDEX_SHA256: [(&str, &str); 6] = [
    (
        ".1.bt2",
        "e25bf5e158b6208be49eab2ee471bacf925b8fbde5e2c2ec8bfda3b533033635",
    ),
    (
        ".2.bt2",
        "94a062f89cf99401e4b37baf107fdd274b11dd317f0bb62e2a75e759318d1e08",
    ),
    (
        ".3.bt2",
        "c19be9a518708c09b458c4382d69d7ff1f8130b84016df99db51898c5b44c531",
    ),
    (
        ".4.bt2",
        "27fd06cedb6201cbe324bc535bc7371155036097dc47a5439c5efb1dc52da685",
    ),
    (
        ".rev.1.bt2",
        "88d15398c3756dddc8e6c8541d1e5343d5b0200f3ea18219e222059f2aa8e593",
    ),
    (
        ".rev.2.bt2",
        "eb66d97870949cabe3f25796c36f8fdba53ec689a9ba662d29589066919fae9b",
    ),
];

/// Assert that `files`, by suffix, are the simulated reference's index:
/// `SIMULATED_INDEX_SHA256`, as `(suffix, SHA-256)` pairs.
pub fn assert_simulated_index(files: &[(&str, Vec<u8>)]) {
    use sha2::Digest;
    let actual: Vec<(&str, String)> = (files.iter())
        .map(|(suffix, bytes)| (*suffix, format!("{:x}", sha2::Sha256::digest(bytes))))
        .collect();
    let expected: Vec<(&str, String)> = (SIMULATED_INDEX_SHA256.iter())
        .map(|&(suffix, hash)| (suffix, hash.to_string()))
        .collect();
    assert_eq!(actual, expected);
}

/// The rows of `tools/testdata/bowtie2-align-simulated.tsv`: native
/// Linux's, as `rows_tsv` writes them, for the simulated reads
/// (`simulated_reads_batches`: the single-end batch, then the paired)
/// aligned through one context against the simulated reference's index at
/// the defaults and one thread. After a bowtie2 bump that changes them, run
/// `test_simulated_reads_align_as_natively` on x86-64 Linux and take the
/// file it writes (`assert_rows`) once the differences are understood.
pub const SIMULATED_ROWS: &str = include_str!("../tools/testdata/bowtie2-align-simulated.tsv");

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
                rng.base()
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
        1 => seq.insert(at, rng.base()),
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

/// The simulated reads as bowtie2-align's input, with their qualities:
/// the single-end reads, and the pairs.
pub fn simulated_reads_batches(reads: &SimulatedReads) -> [RecordBatch; 2] {
    let ids: Vec<&str> = reads.single.iter().map(|(id, _)| id.as_str()).collect();
    let seqs: Vec<&str> = reads.single.iter().map(|(_, r)| r.seq.as_str()).collect();
    let quals: Vec<Option<&str>> = (reads.single.iter())
        .map(|(_, r)| Some(r.qual.as_str()))
        .collect();
    let single = make_single_end_input(&ids, &seqs, &quals);

    let ids: Vec<&str> = reads.paired.iter().map(|(id, _, _)| id.as_str()).collect();
    let seqs1: Vec<&str> = (reads.paired.iter())
        .map(|(_, r, _)| r.seq.as_str())
        .collect();
    let seqs2: Vec<&str> = (reads.paired.iter())
        .map(|(_, _, r)| r.seq.as_str())
        .collect();
    let quals1: Vec<Option<&str>> = (reads.paired.iter())
        .map(|(_, r, _)| Some(r.qual.as_str()))
        .collect();
    let quals2: Vec<Option<&str>> = (reads.paired.iter())
        .map(|(_, _, r)| Some(r.qual.as_str()))
        .collect();
    let paired = make_paired_end_input(&ids, &seqs1, &seqs2, &quals1, &quals2);
    [single, paired]
}

/// bowtie2-align's single-end input: `read_id`, `sequence1` and `qual1`.
pub fn make_single_end_input(
    read_ids: &[&str],
    sequences: &[&str],
    quals: &[Option<&str>],
) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("read_id", DataType::Utf8, false),
        Field::new("sequence1", DataType::Utf8, false),
        Field::new("qual1", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(read_ids.to_vec())),
            Arc::new(StringArray::from(sequences.to_vec())),
            Arc::new(StringArray::from(quals.to_vec())),
        ],
    )
    .unwrap()
}

/// bowtie2-align's paired-end input: `read_id`, `sequence1`,
/// `sequence2`, `qual1` and `qual2`.
pub fn make_paired_end_input(
    read_ids: &[&str],
    sequences1: &[&str],
    sequences2: &[&str],
    quals1: &[Option<&str>],
    quals2: &[Option<&str>],
) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("read_id", DataType::Utf8, false),
        Field::new("sequence1", DataType::Utf8, false),
        Field::new("sequence2", DataType::Utf8, true),
        Field::new("qual1", DataType::Utf8, true),
        Field::new("qual2", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(read_ids.to_vec())),
            Arc::new(StringArray::from(sequences1.to_vec())),
            Arc::new(StringArray::from(sequences2.to_vec())),
            Arc::new(StringArray::from(quals1.to_vec())),
            Arc::new(StringArray::from(quals2.to_vec())),
        ],
    )
    .unwrap()
}
