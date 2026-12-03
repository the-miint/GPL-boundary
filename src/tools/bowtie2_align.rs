use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_void};
use std::ptr;
use std::sync::Arc;

use arrow::array::{
    Array, Int32Array, Int32Builder, Int64Array, StringArray, StringBuilder, UInt16Array,
    UInt8Array,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use crate::tools::{
    c_optional_strings, c_strings, config_bool, config_cint, config_i64, config_knobs_known,
    config_str, holds_nul, non_null, optional_utf8_column, thread_count, utf8_column, ConfigParam,
    FieldDescription, GplTool, OutputDescription, StreamingContext, ToolDescription, ToolOutput,
    ToolRegistration,
};

// ---------------------------------------------------------------------------
// FFI bindings — mirror ext/bowtie2/bt2_api.h
//
// Bowtie2 uses global mutable state behind a mutex. Only one alignment can
// run at a time per process. This is acceptable for GPL-boundary's
// single-invocation model.
// ---------------------------------------------------------------------------

#[repr(C)]
pub struct Bt2AlignConfig {
    pub struct_size: usize,
    pub index_path: *const c_char,
    pub seed: i64,
    pub nthreads: c_int,
    pub preset: c_int,
    pub local_align: c_int,
    pub quiet: c_int,
    pub log_fn: Option<unsafe extern "C" fn(*mut c_void, c_int, *const c_char)>,
    pub log_user_data: *mut c_void,
    // v0.2 fields
    pub k: c_int,
    pub report_all: c_int,
    pub trim5: c_int,
    pub trim3: c_int,
    pub match_bonus: c_int,
    pub mismatch_penalty: c_int,
    pub n_penalty: c_int,
    pub read_gap_open: c_int,
    pub read_gap_extend: c_int,
    pub ref_gap_open: c_int,
    pub ref_gap_extend: c_int,
    pub score_min: *const c_char,
    pub min_insert: c_int,
    pub max_insert: c_int,
    pub mate_orientation: c_int,
    pub no_mixed: c_int,
    pub no_discordant: c_int,
    pub dovetail: c_int,
    pub no_contain: c_int,
    pub no_overlap: c_int,
    pub nofw: c_int,
    pub norc: c_int,
    pub seed_mismatches: c_int,
    pub seed_length: c_int,
    pub max_dp_failures: c_int,
    pub max_seed_rounds: c_int,
    pub no_unal: c_int,
    pub xeq: c_int,
    pub rg_id: *const c_char,
    pub ignore_quals: c_int,
    pub reorder: c_int,
    // v0.3 fields (bt2_api.h, commit 3a6ba62): MIN half of --mp MAX,MIN.
    // Pairs with `mismatch_penalty` (the MAX). Default -1 = mode-dependent.
    pub mismatch_penalty_min: c_int,
    // v0.4 fields (bt2_api.h BT2_API_VERSION_MINOR=4, commit d35e377). Order
    // must match the C struct tail exactly (ABI size check catches size, not
    // reordering). `lowseeds`, the three seed-behaviour knobs and
    // `memory_mapped` are config knobs, applied by build_config (see the
    // `memory_mapped` note there for its default).
    pub lowseeds: *const c_char,
    pub no_exact_upfront: c_int,
    pub no_1mm_upfront: c_int,
    pub deterministic_seeds: c_int,
    pub memory_mapped: c_int,
}

#[repr(C)]
pub struct Bt2AlignOutput {
    pub struct_size: usize,
    pub n_records: usize,
    pub qname: *const *const c_char,
    pub flag: *const i32,
    pub rname: *const *const c_char,
    pub pos: *const i64,
    pub mapq: *const u8,
    pub cigar: *const *const c_char,
    pub rnext: *const *const c_char,
    pub pnext: *const i64,
    pub tlen: *const i64,
    pub seq: *const *const c_char,
    pub qual: *const *const c_char,
    pub tag_as: *const i32,
    pub tag_xs: *const i32,
    pub tag_nm: *const i32,
    pub tag_md: *const *const c_char,
    pub tag_yt: *const *const c_char,
    // v0.3 fields (bt2_api.h BT2_API_VERSION_MINOR=3, commit 7e3f900):
    pub tag_ys: *const i32,
    pub tag_xn: *const i32,
    pub tag_xm: *const i32,
    pub tag_xo: *const i32,
    pub tag_xg: *const i32,
    pub _backing: *mut c_void,
}

#[repr(C)]
pub struct Bt2AlignStats {
    pub n_reads: i64,
    pub n_aligned: i64,
    pub n_unaligned: i64,
    pub n_aligned_concordant: i64,
    pub elapsed_ms: i64,
}

#[repr(C)]
pub struct Bt2Input {
    pub struct_size: usize,
    pub names: *const *const c_char,
    pub seqs: *const *const c_char,
    pub quals: *const *const c_char,
    pub n_reads: usize,
    pub names2: *const *const c_char,
    pub seqs2: *const *const c_char,
    pub quals2: *const *const c_char,
    pub n_reads2: usize,
}

#[allow(non_camel_case_types)]
type bt2_align_ctx_t = c_void;

extern "C" {
    fn bt2_align_config_init(config: *mut Bt2AlignConfig);
    fn bt2_align_create(
        config: *const Bt2AlignConfig,
        error_out: *mut c_int,
    ) -> *mut bt2_align_ctx_t;
    fn bt2_align_destroy(ctx: *mut bt2_align_ctx_t);
    fn bt2_input_init(input: *mut Bt2Input);
    fn bt2_align_run(
        ctx: *mut bt2_align_ctx_t,
        input: *const Bt2Input,
        output_out: *mut *mut Bt2AlignOutput,
        stats_out: *mut Bt2AlignStats,
    ) -> c_int;
    fn bt2_align_output_free(output: *mut Bt2AlignOutput);
    fn bt2_align_last_error(ctx: *const bt2_align_ctx_t) -> *const c_char;
}

use crate::tools::bowtie2_ffi::{bt2_strerror, BOWTIE2_VERSION, BT2_OK, HAS_THREADS};

// Preset constants
const BT2_PRESET_VERY_FAST: c_int = 0;
const BT2_PRESET_FAST: c_int = 1;
const BT2_PRESET_SENSITIVE: c_int = 2;
const BT2_PRESET_VERY_SENSITIVE: c_int = 3;

// Mate orientation constants
const BT2_MATE_FR: c_int = 0;
const BT2_MATE_RF: c_int = 1;
const BT2_MATE_FF: c_int = 2;

// bowtie2's `--mp` option is MX,MN (max,min). `mismatch_penalty` sets MX and
// `mismatch_penalty_min` sets MN; an unset side falls back to bowtie2's
// compiled-in default below (see ext/bowtie2/scoring.h). The C argv builder
// emits the pair the same way, so these defaults mirror what bowtie2 will use.
// bowtie2 rejects the pair when MN > MX; we pre-check that here so the batch
// fails with a knob-named message instead of a generic parser error.
const BT2_DEFAULT_MM_PENALTY_MIN: c_int = 2;
const BT2_DEFAULT_MM_PENALTY_MAX: c_int = 6;

// A WebAssembly build of bowtie2 has no memory-mapped index (build.rs builds
// it without `BOWTIE_MM`), so there `memory_mapped` defaults to false and
// `true` is refused.
const MEMORY_MAPPED_DEFAULT: bool = !cfg!(target_os = "emscripten");
const MEMORY_MAPPED_DESCRIPTION: &str = if cfg!(target_os = "emscripten") {
    "Memory-map the index files (--mm). A WebAssembly build has no memory mapping: \
     false is the default and the only value accepted"
} else {
    "Memory-map the index files (--mm) instead of reading them into \
     a private buffer. Defaults to true: it turns the per-batch \
     index reload into a page-cache mmap (minor faults) rather than \
     a whole-index read-copy. Set false to contrast the fault/RSS \
     profile for diagnostics"
};

// ---------------------------------------------------------------------------
// Log callback
// ---------------------------------------------------------------------------

unsafe extern "C" fn stderr_log_callback(
    _user_data: *mut c_void,
    _level: c_int,
    msg: *const c_char,
) {
    if !msg.is_null() {
        let s = CStr::from_ptr(msg).to_string_lossy();
        // bowtie2 routes cerr through LogCallbackStreambuf, which flushes one
        // line per call with the trailing newline stripped. Re-add it with
        // eprintln! so successive log lines don't run together — and so a
        // bowtie2 error line isn't concatenated with a following runtime
        // message (e.g. "terminate called ...") on the same line.
        eprintln!("{s}");
    }
}

// ---------------------------------------------------------------------------
// Arrow schemas
// ---------------------------------------------------------------------------

fn output_schema() -> Schema {
    Schema::new(vec![
        Field::new("read_id", DataType::Utf8, false),
        Field::new("flags", DataType::UInt16, false),
        Field::new("reference", DataType::Utf8, false),
        Field::new("position", DataType::Int64, false),
        Field::new("stop_position", DataType::Int64, false),
        Field::new("mapq", DataType::UInt8, false),
        Field::new("cigar", DataType::Utf8, false),
        Field::new("mate_reference", DataType::Utf8, false),
        Field::new("mate_position", DataType::Int64, false),
        Field::new("template_length", DataType::Int64, false),
        Field::new("tag_as", DataType::Int32, true),
        Field::new("tag_xs", DataType::Int32, true),
        Field::new("tag_ys", DataType::Int32, true),
        Field::new("tag_xn", DataType::Int32, true),
        Field::new("tag_xm", DataType::Int32, true),
        Field::new("tag_xo", DataType::Int32, true),
        Field::new("tag_xg", DataType::Int32, true),
        Field::new("tag_nm", DataType::Int32, true),
        Field::new("tag_yt", DataType::Utf8, true),
        Field::new("tag_md", DataType::Utf8, true),
        Field::new("tag_sa", DataType::Utf8, true),
    ])
}

// ---------------------------------------------------------------------------
// Tool struct and registration
// ---------------------------------------------------------------------------

pub struct Bowtie2AlignTool;

inventory::submit! {
    ToolRegistration {
        create: || Box::new(Bowtie2AlignTool),
    }
}

/// The alignments output: one row per SAM record. Its columns, as
/// --describe lists them, are `output_schema`'s.
const ALIGNMENTS: OutputDescription = OutputDescription {
    label: "alignments",
    schema: &[
        FieldDescription {
            name: "read_id",
            arrow_type: "Utf8",
            nullable: false,
            description: "Read name (QNAME)",
        },
        FieldDescription {
            name: "flags",
            arrow_type: "UInt16",
            nullable: false,
            description: "SAM flags",
        },
        FieldDescription {
            name: "reference",
            arrow_type: "Utf8",
            nullable: false,
            description: "Reference sequence name (RNAME); * if unmapped",
        },
        FieldDescription {
            name: "position",
            arrow_type: "Int64",
            nullable: false,
            description: "1-based leftmost position (POS); 0 if unmapped",
        },
        FieldDescription {
            name: "stop_position",
            arrow_type: "Int64",
            nullable: false,
            description: "1-based inclusive end on reference; \
                          derived from POS + reference-length(CIGAR) - 1; \
                          0 if unmapped",
        },
        FieldDescription {
            name: "mapq",
            arrow_type: "UInt8",
            nullable: false,
            description: "Mapping quality (MAPQ)",
        },
        FieldDescription {
            name: "cigar",
            arrow_type: "Utf8",
            nullable: false,
            description: "CIGAR string; * if unmapped",
        },
        FieldDescription {
            name: "mate_reference",
            arrow_type: "Utf8",
            nullable: false,
            description: "Mate reference name (RNEXT); * if unavailable",
        },
        FieldDescription {
            name: "mate_position",
            arrow_type: "Int64",
            nullable: false,
            description: "Mate position (PNEXT); 0 if unavailable",
        },
        FieldDescription {
            name: "template_length",
            arrow_type: "Int64",
            nullable: false,
            description: "Template length (TLEN); 0 if unavailable",
        },
        FieldDescription {
            name: "tag_as",
            arrow_type: "Int32",
            nullable: true,
            description: "AS:i alignment score; null if absent",
        },
        FieldDescription {
            name: "tag_xs",
            arrow_type: "Int32",
            nullable: true,
            description: "XS:i second-best alignment score; null if absent",
        },
        FieldDescription {
            name: "tag_ys",
            arrow_type: "Int32",
            nullable: true,
            description: "YS:i mate alignment score (paired-end); \
                          null on single-end or when mate is unaligned",
        },
        FieldDescription {
            name: "tag_xn",
            arrow_type: "Int32",
            nullable: true,
            description: "XN:i ambiguous bases in covered reference; \
                          null if read is unmapped",
        },
        FieldDescription {
            name: "tag_xm",
            arrow_type: "Int32",
            nullable: true,
            description: "XM:i mismatches; null if read is unmapped",
        },
        FieldDescription {
            name: "tag_xo",
            arrow_type: "Int32",
            nullable: true,
            description: "XO:i gap opens; null if read is unmapped",
        },
        FieldDescription {
            name: "tag_xg",
            arrow_type: "Int32",
            nullable: true,
            description: "XG:i gap extensions (incl. opens); \
                          null if read is unmapped",
        },
        FieldDescription {
            name: "tag_nm",
            arrow_type: "Int32",
            nullable: true,
            description: "NM:i edit distance; null if absent",
        },
        FieldDescription {
            name: "tag_yt",
            arrow_type: "Utf8",
            nullable: true,
            description: "YT:Z pairing type (UU/CP/DP/UP); null if absent",
        },
        FieldDescription {
            name: "tag_md",
            arrow_type: "Utf8",
            nullable: true,
            description: "MD:Z mismatch string; null if absent",
        },
        FieldDescription {
            name: "tag_sa",
            arrow_type: "Utf8",
            nullable: true,
            description: "SA:Z chimeric alignment string; always null \
                          (bowtie2 does not emit SA). Carried for parity \
                          with HTSlib-derived schemas.",
        },
    ],
};

// ---------------------------------------------------------------------------
// Input data
// ---------------------------------------------------------------------------

struct Bt2InputData {
    read_ids: Vec<String>,
    seqs1: Vec<String>,
    quals1: Vec<Option<String>>,
    seqs2: Option<Vec<String>>,
    quals2: Option<Vec<Option<String>>>,
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Reject mixed null/non-null in quality columns and FASTA-on-one-mate /
/// FASTQ-on-the-other inputs. miint relies on this to surface a clean
/// SQL-level diagnostic instead of a cryptic bowtie2 internal error.
///
/// Rules:
///   - `qual1` must be uniformly null (FASTA) or uniformly non-null (FASTQ)
///     across all rows in the submission.
///   - In paired-end mode (`seqs2.is_some()`), `qual2` must be uniform under
///     the same rule.
///   - In paired-end mode, the q1 and q2 null-states must agree. A missing
///     `qual2` column counts as "all null" (i.e. paired FASTA on mate 2).
fn validate_qual_uniformity(
    quals1: &[Option<String>],
    seqs2: &Option<Vec<String>>,
    quals2: &Option<Vec<Option<String>>>,
) -> Result<(), String> {
    let n = quals1.len();
    let q1_null = quals1.iter().filter(|q| q.is_none()).count();
    let q1_non_null = n - q1_null;
    if q1_null != 0 && q1_non_null != 0 {
        return Err(format!(
            "qual1 has mix of null and non-null values across {n} rows \
             ({q1_null} null, {q1_non_null} non-null); within a single \
             submission, qual1 must be uniformly null (FASTA) or uniformly \
             non-null (FASTQ)."
        ));
    }

    if seqs2.is_none() {
        // Single-end: qual2 state is irrelevant.
        return Ok(());
    }

    // Paired-end: validate qual2 the same way.
    let q2_non_null = match quals2 {
        Some(v) => {
            let q2_null = v.iter().filter(|q| q.is_none()).count();
            let q2_non_null = v.len() - q2_null;
            if q2_null != 0 && q2_non_null != 0 {
                return Err(format!(
                    "qual2 has mix of null and non-null values across {} rows \
                     ({q2_null} null, {q2_non_null} non-null); within a single \
                     submission, qual2 must be uniformly null (FASTA) or \
                     uniformly non-null (FASTQ).",
                    v.len()
                ));
            }
            q2_non_null
        }
        None => 0,
    };

    let q1_is_set = q1_non_null > 0;
    let q2_is_set = q2_non_null > 0;
    if q1_is_set != q2_is_set {
        return Err(format!(
            "paired-end input: qual1 and qual2 must be uniformly present \
             (FASTQ on both mates) or uniformly absent (FASTA on both mates); \
             got qual1={} and qual2={}. Cannot mix FASTA on one mate with \
             FASTQ on the other.",
            if q1_is_set { "non-null" } else { "null" },
            if q2_is_set { "non-null" } else { "null" },
        ));
    }

    Ok(())
}

/// Check a read as bowtie2's in-memory parser would take it, reading a `.`
/// in its sequence as `N`, as bowtie2's FASTA and FASTQ parsers do. That
/// parser drops a sequence character that is not a letter, skips an empty
/// read (no output row), and fails the batch, without a reason, on a quality
/// outside Phred+33 or a quality count unlike the read's length; each is
/// refused here instead, naming the input row and column.
fn check_read(
    row: usize,
    seq_column: &str,
    seq: &mut String,
    qual_column: &str,
    qual: Option<&str>,
) -> Result<(), String> {
    if seq.is_empty() {
        return Err(format!(
            "input row {row}: {seq_column} is empty (bowtie2 would skip the read, with no \
             output row)"
        ));
    }
    let not_a_base = |c: &char| !c.is_ascii_alphabetic() && *c != '.';
    if let Some((i, c)) = seq.chars().enumerate().find(|(_, c)| not_a_base(c)) {
        if c == '\0' {
            return Err(holds_nul(row, seq_column));
        }
        return Err(format!(
            "input row {row}: {seq_column} holds {c:?} at position {} (bowtie2 reads letters, \
             and '.' as N, and would drop it)",
            i + 1
        ));
    }
    if seq.contains('.') {
        *seq = seq.replace('.', "N");
    }
    if let Some(qual) = qual {
        let phred33 = '!'..='\u{7f}';
        if let Some((i, c)) = qual.chars().enumerate().find(|(_, c)| !phred33.contains(c)) {
            if c == '\0' {
                return Err(holds_nul(row, qual_column));
            }
            return Err(format!(
                "input row {row}: {qual_column} holds {c:?} at position {}, outside Phred+33 \
                 ('!' to DEL)",
                i + 1
            ));
        }
        if qual.len() != seq.len() {
            return Err(format!(
                "input row {row}: {qual_column} has {} qualities for a read of {} bases",
                qual.len(),
                seq.len()
            ));
        }
    }
    Ok(())
}

impl Bowtie2AlignTool {
    /// The reads of the input batches, copied out; at least one.
    fn reads(batches: &[RecordBatch]) -> Result<Bt2InputData, String> {
        let reads = Self::read_input(batches)?;
        if reads.read_ids.is_empty() {
            return Err("At least 1 read required".to_string());
        }
        Ok(reads)
    }

    fn read_input(batches: &[RecordBatch]) -> Result<Bt2InputData, String> {
        let mut read_ids = Vec::new();
        let mut seqs1 = Vec::new();
        let mut quals1: Vec<Option<String>> = Vec::new();
        let mut seqs2: Option<Vec<String>> = None;
        // One per paired read: a paired batch without a qual2 column adds
        // nulls, so qual2 covers every read the C library is given
        let mut paired_quals2: Vec<Option<String>> = Vec::new();
        let mut any_qual2_column = false;

        for batch in batches {
            let id_col = utf8_column(batch, "read_id")?;
            let seq1_col = utf8_column(batch, "sequence1")?;
            // qual1 is optional (nullable for FASTA)
            let q1_col = optional_utf8_column(batch, "qual1")?;
            // sequence2 is optional (nullable, paired indicator)
            let seq2_col = optional_utf8_column(batch, "sequence2")?;
            let q2_col = optional_utf8_column(batch, "qual2")?;

            for i in 0..batch.num_rows() {
                let row = read_ids.len() + 1;
                read_ids.push(non_null(id_col, i, row, "read_id")?.to_string());
                seqs1.push(non_null(seq1_col, i, row, "sequence1")?.to_string());

                quals1.push(match q1_col {
                    Some(col) if !col.is_null(i) => Some(col.value(i).to_string()),
                    _ => None,
                });
            }

            // Detect paired-end from sequence2 column having non-null values
            if let Some(s2) = seq2_col {
                let has_non_null = (0..batch.num_rows()).any(|i| !s2.is_null(i));
                if has_non_null {
                    let buf = seqs2.get_or_insert_with(Vec::new);
                    for i in 0..batch.num_rows() {
                        if s2.is_null(i) {
                            return Err(
                                "sequence2 has mix of null and non-null values; all must be non-null for paired-end"
                                    .to_string(),
                            );
                        }
                        buf.push(s2.value(i).to_string());
                    }

                    any_qual2_column |= q2_col.is_some();
                    for i in 0..batch.num_rows() {
                        paired_quals2.push(
                            (q2_col.filter(|q2| !q2.is_null(i))).map(|q2| q2.value(i).to_string()),
                        );
                    }
                }
            }
        }

        // Paired-end mode must be uniform across all batches of the
        // input. The FFI call passes `n_reads2 = read_ids.len()`, so
        // if seqs2 covers fewer rows than read_ids (because some batches
        // were paired and others were single-end) the C library would
        // read past the end of the pointer array. Reject explicitly.
        if let Some(ref s2) = seqs2 {
            if s2.len() != read_ids.len() {
                return Err(format!(
                    "inconsistent paired-end mode across batches in a single \
                     input: {} total reads but only {} have non-null sequence2. \
                     One submission must be entirely paired-end or entirely \
                     single-end; switch modes across separate submissions instead.",
                    read_ids.len(),
                    s2.len(),
                ));
            }
        }

        // No qual2 column in any batch: no qual2 array at all
        let quals2 = any_qual2_column.then_some(paired_quals2);
        validate_qual_uniformity(&quals1, &seqs2, &quals2)?;

        for (i, read_id) in read_ids.iter().enumerate() {
            let row = i + 1;
            if read_id.contains('\t') {
                return Err(format!(
                    "input row {row}: read_id holds a tab (bowtie2 would read it as a field \
                     separator)"
                ));
            }
            check_read(
                row,
                "sequence1",
                &mut seqs1[i],
                "qual1",
                quals1[i].as_deref(),
            )?;
            if let Some(seqs2) = seqs2.as_mut() {
                let qual2 = quals2.as_ref().and_then(|q| q[i].as_deref());
                check_read(row, "sequence2", &mut seqs2[i], "qual2", qual2)?;
            }
        }

        Ok(Bt2InputData {
            read_ids,
            seqs1,
            quals1,
            seqs2,
            quals2,
        })
    }
}

/// Parse preset string to (preset_int, local_align_int).
/// Accepts: "very-fast", "fast", "sensitive", "very-sensitive",
/// and the -local variants: "very-fast-local", etc.
fn parse_preset(s: &str) -> Result<(c_int, c_int), String> {
    match s {
        "very-fast" => Ok((BT2_PRESET_VERY_FAST, 0)),
        "fast" => Ok((BT2_PRESET_FAST, 0)),
        "sensitive" => Ok((BT2_PRESET_SENSITIVE, 0)),
        "very-sensitive" => Ok((BT2_PRESET_VERY_SENSITIVE, 0)),
        "very-fast-local" => Ok((BT2_PRESET_VERY_FAST, 1)),
        "fast-local" => Ok((BT2_PRESET_FAST, 1)),
        "sensitive-local" => Ok((BT2_PRESET_SENSITIVE, 1)),
        "very-sensitive-local" => Ok((BT2_PRESET_VERY_SENSITIVE, 1)),
        other => Err(format!("Unknown preset: {other}")),
    }
}

/// Parse mate orientation string to BT2_MATE_* constant.
fn parse_mate_orientation(s: &str) -> Result<c_int, String> {
    match s {
        "fr" => Ok(BT2_MATE_FR),
        "rf" => Ok(BT2_MATE_RF),
        "ff" => Ok(BT2_MATE_FF),
        other => Err(format!("Unknown mate_orientation: {other}")),
    }
}

/// Build a Bt2AlignConfig from JSON config, checking every knob.
/// Returns the config and a Vec<CString> that must be kept alive for the
/// duration of the config's use (the config holds raw pointers into them).
fn build_config(config: &serde_json::Value) -> Result<(Bt2AlignConfig, Vec<CString>), String> {
    config_knobs_known(config, &Bowtie2AlignTool.describe().config_params)?;
    let mut bt2: Bt2AlignConfig = unsafe { std::mem::zeroed() };
    unsafe { bt2_align_config_init(&mut bt2) };

    let mut cstrings: Vec<CString> = Vec::new();

    // index_path (required)
    let index_path_str = config_str(config, "index_path")?
        .ok_or("index_path is required (string path to bowtie2 index basename)")?;
    let index_path_c =
        CString::new(index_path_str).map_err(|_| "index_path contains interior null byte")?;
    bt2.index_path = index_path_c.as_ptr();
    cstrings.push(index_path_c);

    // Core
    if let Some(v) = config_i64(config, "seed")? {
        bt2.seed = v;
    }
    if let Some(v) = config_cint(config, "nthreads")? {
        bt2.nthreads = thread_count("nthreads", v, HAS_THREADS)?;
    }
    if let Some(s) = config_str(config, "preset")? {
        let (preset, local) = parse_preset(s)?;
        bt2.preset = preset;
        bt2.local_align = local;
    }
    if let Some(v) = config_bool(config, "local_align")? {
        bt2.local_align = if v { 1 } else { 0 };
    }

    // Reporting
    if let Some(v) = config_cint(config, "k")? {
        bt2.k = v;
    }
    if let Some(v) = config_bool(config, "report_all")? {
        bt2.report_all = if v { 1 } else { 0 };
    }

    // Trimming
    if let Some(v) = config_cint(config, "trim5")? {
        bt2.trim5 = v;
    }
    if let Some(v) = config_cint(config, "trim3")? {
        bt2.trim3 = v;
    }

    // Scoring (JSON null / absent -> keep sentinel -1 from config_init)
    if let Some(v) = config_cint(config, "match_bonus")? {
        bt2.match_bonus = v;
    }
    // `mismatch_penalty` maps to bowtie2's `--mp` MAX, `mismatch_penalty_min`
    // to the MIN. Either being set makes the C side emit a `MX,MN` pair.
    let mp_max = config_cint(config, "mismatch_penalty")?;
    let mp_min = config_cint(config, "mismatch_penalty_min")?;
    if let Some(v) = mp_max {
        bt2.mismatch_penalty = v;
    }
    if let Some(v) = mp_min {
        bt2.mismatch_penalty_min = v;
    }
    if mp_max.is_some() || mp_min.is_some() {
        // Mirror bowtie2's MX,MN validation: an unset side defaults to the
        // compiled-in value, and the pair is rejected when MN > MX. bowtie2
        // itself now returns a clean error for this (commit 3a6ba62), but
        // checking here fails before context creation with a knob-named
        // message — e.g. woltka's mismatch_penalty=1 alone (MN defaults to 2)
        // is the common foot-gun and the fix is to set mismatch_penalty_min=1
        // too.
        let eff_max = mp_max.unwrap_or(BT2_DEFAULT_MM_PENALTY_MAX);
        let eff_min = mp_min.unwrap_or(BT2_DEFAULT_MM_PENALTY_MIN);
        if eff_min > eff_max {
            return Err(format!(
                "mismatch penalty MIN ({eff_min}) exceeds MAX ({eff_max}); \
                 bowtie2's `--mp MAX,MIN` requires MAX >= MIN. \
                 mismatch_penalty sets MAX (unset defaults to \
                 {BT2_DEFAULT_MM_PENALTY_MAX}), mismatch_penalty_min sets MIN \
                 (unset defaults to {BT2_DEFAULT_MM_PENALTY_MIN}). For a low \
                 symmetric penalty (e.g. `--mp 1,1`), set both to the same \
                 value."
            ));
        }
    }
    if let Some(v) = config_cint(config, "n_penalty")? {
        bt2.n_penalty = v;
    }
    if let Some(v) = config_cint(config, "read_gap_open")? {
        bt2.read_gap_open = v;
    }
    if let Some(v) = config_cint(config, "read_gap_extend")? {
        bt2.read_gap_extend = v;
    }
    if let Some(v) = config_cint(config, "ref_gap_open")? {
        bt2.ref_gap_open = v;
    }
    if let Some(v) = config_cint(config, "ref_gap_extend")? {
        bt2.ref_gap_extend = v;
    }
    if let Some(s) = config_str(config, "score_min")? {
        let c = CString::new(s).map_err(|_| "score_min contains interior null byte")?;
        bt2.score_min = c.as_ptr();
        cstrings.push(c);
    }

    // Paired-end
    if let Some(v) = config_cint(config, "min_insert")? {
        bt2.min_insert = v;
    }
    if let Some(v) = config_cint(config, "max_insert")? {
        bt2.max_insert = v;
    }
    if let Some(s) = config_str(config, "mate_orientation")? {
        bt2.mate_orientation = parse_mate_orientation(s)?;
    }
    if let Some(v) = config_bool(config, "no_mixed")? {
        bt2.no_mixed = if v { 1 } else { 0 };
    }
    if let Some(v) = config_bool(config, "no_discordant")? {
        bt2.no_discordant = if v { 1 } else { 0 };
    }
    if let Some(v) = config_bool(config, "dovetail")? {
        bt2.dovetail = if v { 1 } else { 0 };
    }
    if let Some(v) = config_bool(config, "no_contain")? {
        bt2.no_contain = if v { 1 } else { 0 };
    }
    if let Some(v) = config_bool(config, "no_overlap")? {
        bt2.no_overlap = if v { 1 } else { 0 };
    }

    // Strand
    if let Some(v) = config_bool(config, "nofw")? {
        bt2.nofw = if v { 1 } else { 0 };
    }
    if let Some(v) = config_bool(config, "norc")? {
        bt2.norc = if v { 1 } else { 0 };
    }

    // Effort
    if let Some(v) = config_cint(config, "seed_mismatches")? {
        bt2.seed_mismatches = v;
    }
    if let Some(v) = config_cint(config, "seed_length")? {
        bt2.seed_length = v;
    }
    if let Some(v) = config_cint(config, "max_dp_failures")? {
        bt2.max_dp_failures = v;
    }
    if let Some(v) = config_cint(config, "max_seed_rounds")? {
        bt2.max_seed_rounds = v;
    }

    // Effort / seeding (bt2 C API v0.4, commit d35e377)
    if let Some(s) = config_str(config, "lowseeds")? {
        let c = CString::new(s).map_err(|_| "lowseeds contains interior null byte")?;
        bt2.lowseeds = c.as_ptr();
        cstrings.push(c);
    }
    if let Some(v) = config_bool(config, "no_exact_upfront")? {
        bt2.no_exact_upfront = if v { 1 } else { 0 };
    }
    if let Some(v) = config_bool(config, "no_1mm_upfront")? {
        bt2.no_1mm_upfront = if v { 1 } else { 0 };
    }
    if let Some(v) = config_bool(config, "deterministic_seeds")? {
        bt2.deterministic_seeds = if v { 1 } else { 0 };
    }
    // bowtie2 couples -d/--deterministic-seeds with -a (report_all) and the two
    // upfront-disable flags, and rejects it alongside -k. The C parser enforces
    // this (BT2_ERR_INVALID_CONFIG at create time), but we surface it here with
    // a knob-named message — same convention as the --mp MIN>MAX check above.
    // report_all / k are already applied above, so we read the resolved struct.
    if bt2.deterministic_seeds != 0 {
        let mut missing: Vec<&str> = Vec::new();
        if bt2.report_all == 0 {
            missing.push("report_all");
        }
        if bt2.no_exact_upfront == 0 {
            missing.push("no_exact_upfront");
        }
        if bt2.no_1mm_upfront == 0 {
            missing.push("no_1mm_upfront");
        }
        if !missing.is_empty() {
            return Err(format!(
                "deterministic_seeds requires {} to also be set; bowtie2 couples \
                 -d/--deterministic-seeds with -a and the upfront-disable flags for \
                 reproducible seed selection",
                missing.join(", ")
            ));
        }
        if bt2.k != 0 {
            return Err(
                "deterministic_seeds is incompatible with k; bowtie2 rejects \
                        -d together with -k. Use report_all instead of k for \
                        reproducible multi-alignment reporting"
                    .to_string(),
            );
        }
    }

    // SAM output
    if let Some(v) = config_bool(config, "no_unal")? {
        bt2.no_unal = if v { 1 } else { 0 };
    }
    if let Some(v) = config_bool(config, "xeq")? {
        bt2.xeq = if v { 1 } else { 0 };
    }
    if let Some(s) = config_str(config, "rg_id")? {
        let c = CString::new(s).map_err(|_| "rg_id contains interior null byte")?;
        bt2.rg_id = c.as_ptr();
        cstrings.push(c);
    }

    // Other
    if let Some(v) = config_bool(config, "ignore_quals")? {
        bt2.ignore_quals = if v { 1 } else { 0 };
    }
    if let Some(v) = config_bool(config, "reorder")? {
        bt2.reorder = if v { 1 } else { 0 };
    }

    // Index loading: memory-map the index (--mm). GPL-boundary's daemon reuses
    // one context across many batches against a stable, caller-owned on-disk
    // index, so mmap is strictly beneficial in the common case: it replaces the
    // per-batch whole-index read-copy (and its RSS churn + major page faults)
    // with shared page-cache-backed mmap (cheap minor faults). It therefore
    // defaults to on. It is exposed as a caller knob so a diagnostic run can
    // turn it off and contrast the fault/RSS profile (the upstream C API caps
    // the win — see the Bowtie2StreamingContext note). Not in a WebAssembly
    // build (`MEMORY_MAPPED_DEFAULT`).
    bt2.memory_mapped = c_int::from(MEMORY_MAPPED_DEFAULT);
    if let Some(v) = config_bool(config, "memory_mapped")? {
        if v && !MEMORY_MAPPED_DEFAULT {
            return Err(
                "memory_mapped must be false in a WebAssembly build, which has no \
                 memory-mapped index"
                    .to_string(),
            );
        }
        bt2.memory_mapped = if v { 1 } else { 0 };
    }

    // Log callback
    bt2.quiet = 1;
    if config_bool(config, "verbose")?.unwrap_or(false) {
        bt2.log_fn = Some(stderr_log_callback);
    }

    Ok((bt2, cstrings))
}

// ---------------------------------------------------------------------------
// Streaming context
// ---------------------------------------------------------------------------

/// Holds a bowtie2 alignment context for batched streaming. We call
/// `bt2_align_create` once and reuse the `ctx` across every `run_batch`, so the
/// daemon-side "one context = one resident worker" contract holds here.
/// `execute` opens one for its single batch.
///
/// CAVEAT (as of the v2.5.5-miint pin, bt2 C API v0.5): the C API does NOT keep
/// the FM-index resident across calls. `bt2_align_create` loads no `Ebwt`; each
/// `bt2_align_run` calls `driver<T>()`, which reconstructs the index every
/// batch. The reuse above only amortizes process spawn + config-string
/// ownership, not the index load itself.
///
/// We mitigate this with `--mm`, which `build_config` enables by default
/// (`memory_mapped = 1` unless the caller passes `"memory_mapped": false`):
/// the per-batch reload becomes a memory-map + minor faults against shared
/// page-cache pages instead of a full whole-index read-copy, which removed the
/// bulk of the ~30-40% reload tax. A fully resident index would need the
/// upstream persistent-`Ebwt` refactor, declined as too complex (the
/// `driver<T>()` surgery).
struct Bowtie2StreamingContext {
    ctx: *mut bt2_align_ctx_t,
    /// CStrings backing the config's raw pointers. Kept alive for the session
    /// in case the C library retains references (safe even if it deep-copies).
    _config_cstrings: Vec<CString>,
}

// Safety (Send, which StreamingContext requires): the context may be
// made on one thread and used and destroyed on another, because between
// calls its state is heap memory reached through `ctx` (the configuration;
// each run rebuilds the index, see above), not thread-local storage. The
// only thread-local storage in the library's sources is its read queues'
// (concurrentqueue.h), within a run. One thread at a time reaches `ctx`:
// only `&mut self` methods and Drop use it.
unsafe impl Send for Bowtie2StreamingContext {}

impl Drop for Bowtie2StreamingContext {
    fn drop(&mut self) {
        if !self.ctx.is_null() {
            unsafe { bt2_align_destroy(self.ctx) };
        }
    }
}

impl Bowtie2StreamingContext {
    /// The aligner for `config`: its bowtie2 config, and the context made
    /// from it.
    fn open(config: &serde_json::Value) -> Result<Self, String> {
        Self::create(build_config(config)?)
    }

    /// The context made from a bowtie2 config `build_config` made.
    fn create(
        (bt2_config, config_cstrings): (Bt2AlignConfig, Vec<CString>),
    ) -> Result<Self, String> {
        unsafe {
            let mut error_code: c_int = 0;
            let ctx = bt2_align_create(&bt2_config, &mut error_code);
            if ctx.is_null() {
                let cat = CStr::from_ptr(bt2_strerror(error_code))
                    .to_string_lossy()
                    .into_owned();
                return Err(format!("Failed to create bowtie2 context: {cat}"));
            }
            Ok(Self {
                ctx,
                _config_cstrings: config_cstrings,
            })
        }
    }

    /// Align the reads on the context: the alignments and the run's stats.
    fn align(&mut self, reads: &Bt2InputData) -> Result<ToolOutput, String> {
        // The C input arrays, dropped after bt2_align_run
        let names = c_strings(&reads.read_ids, "read_id")?;
        let seqs1 = c_strings(&reads.seqs1, "sequence1")?;
        let quals1 = c_optional_strings(&reads.quals1, "qual1")?;
        let seqs2 = (reads.seqs2.as_deref())
            .map(|seqs| c_strings(seqs, "sequence2"))
            .transpose()?;
        let quals2 = (reads.quals2.as_deref())
            .map(|quals| c_optional_strings(quals, "qual2"))
            .transpose()?;

        let name_ptrs: Vec<*const c_char> = names.iter().map(|s| s.as_ptr()).collect();
        let seq1_ptrs: Vec<*const c_char> = seqs1.iter().map(|s| s.as_ptr()).collect();
        let qual1_ptrs = c_ptrs(&quals1);
        // FASTA (no qual1 at all): a null quals array
        let all_quals_null = quals1.iter().all(Option::is_none);
        let seq2_ptrs: Option<Vec<*const c_char>> =
            (seqs2.as_ref()).map(|seqs| seqs.iter().map(|s| s.as_ptr()).collect());
        let qual2_ptrs = quals2.as_deref().map(c_ptrs);

        unsafe {
            let mut bt2_input: Bt2Input = std::mem::zeroed();
            bt2_input_init(&mut bt2_input);
            bt2_input.names = name_ptrs.as_ptr();
            bt2_input.seqs = seq1_ptrs.as_ptr();
            bt2_input.quals = if all_quals_null {
                ptr::null()
            } else {
                qual1_ptrs.as_ptr()
            };
            bt2_input.n_reads = reads.read_ids.len();

            if let Some(ref s2_ptrs) = seq2_ptrs {
                bt2_input.names2 = name_ptrs.as_ptr(); // same names for mate 2
                bt2_input.seqs2 = s2_ptrs.as_ptr();
                bt2_input.quals2 = match qual2_ptrs.as_ref() {
                    Some(q2) => q2.as_ptr(),
                    None => ptr::null(),
                };
                bt2_input.n_reads2 = reads.read_ids.len();
            }

            let mut output: *mut Bt2AlignOutput = ptr::null_mut();
            let mut stats: Bt2AlignStats = std::mem::zeroed();

            let rc = bt2_align_run(self.ctx, &bt2_input, &mut output, &mut stats);

            if rc != BT2_OK {
                let cat = CStr::from_ptr(bt2_strerror(rc))
                    .to_string_lossy()
                    .into_owned();
                let detail = CStr::from_ptr(bt2_align_last_error(self.ctx))
                    .to_string_lossy()
                    .into_owned();
                return Err(format!("{cat}: {detail}"));
            }

            // The batch copies the output, which is freed here on either
            // outcome of the conversion
            let batch = soa_to_record_batch(&*output);
            bt2_align_output_free(output);

            let result = serde_json::json!({
                "n_reads": stats.n_reads,
                "n_aligned": stats.n_aligned,
                "n_unaligned": stats.n_unaligned,
                "n_aligned_concordant": stats.n_aligned_concordant,
                "elapsed_ms": stats.elapsed_ms,
            });
            Ok(ToolOutput {
                outputs: vec![(ALIGNMENTS.label, batch?)],
                result,
            })
        }
    }
}

impl StreamingContext for Bowtie2StreamingContext {
    fn run_batch(&mut self, input: Vec<RecordBatch>) -> Result<ToolOutput, String> {
        let reads = Bowtie2AlignTool::reads(&input)?;
        // Copied out: release the input before the alignment
        drop(input);
        self.align(&reads)
    }
}

/// Pointers to C strings, null for a None.
fn c_ptrs(strings: &[Option<CString>]) -> Vec<*const c_char> {
    (strings.iter())
        .map(|s| s.as_ref().map_or(ptr::null(), |c| c.as_ptr()))
        .collect()
}

/// SAM flag bit for an unmapped read (BAM_FUNMAP).
const SAM_FLAG_UNMAPPED: u16 = 0x4;

/// Sum the reference-consuming op lengths in a CIGAR string.
///
/// Reference-consuming ops per the SAM spec: M, D, N, =, X. The other ops
/// (I, S, H, P) consume the read but not the reference. Returns 0 for the
/// unmapped sentinel "*" or for any unparsable token (the latter is a
/// defensive choice: bowtie2 controls the CIGAR string and won't produce
/// junk, but a 0 fallback keeps the derived `stop_position` from going
/// negative if something upstream ever does).
fn cigar_reference_length(cigar: &str) -> i64 {
    if cigar == "*" || cigar.is_empty() {
        return 0;
    }
    let mut total: i64 = 0;
    let mut num: i64 = 0;
    for b in cigar.bytes() {
        match b {
            b'0'..=b'9' => {
                num = num * 10 + (b - b'0') as i64;
            }
            b'M' | b'D' | b'N' | b'=' | b'X' => {
                total += num;
                num = 0;
            }
            b'I' | b'S' | b'H' | b'P' => {
                num = 0;
            }
            _ => return 0,
        }
    }
    // Trailing digits with no terminating op = malformed. Returning the
    // partial total would silently drop the unterminated run, which is
    // worse than the explicit 0 fallback used for unknown ops above.
    if num != 0 {
        return 0;
    }
    total
}

/// Convert bt2_align_output_t SOA arrays into an Arrow RecordBatch.
///
/// Skips seq and qual from the C output (caller already has the reads).
/// Handles nullable tags:
///   - `tag_as` / `tag_nm` / `tag_md` / `tag_yt`: NULL pointer = all-null column.
///   - `tag_xs` / `tag_ys`: per-record `INT32_MIN` sentinel → NULL (bowtie2's
///     "absent" convention for those score fields).
///   - `tag_xn` / `tag_xm` / `tag_xo` / `tag_xg`: bowtie2 returns 0 for unaligned
///     records; we re-map those to NULL using the SAM unmapped flag (0x4) so
///     downstream SQL `IS NULL` semantics match miint's prior HTSlib path.
///   - `tag_sa`: bowtie2 never emits SA. Always NULL; carried for schema parity.
unsafe fn soa_to_record_batch(output: &Bt2AlignOutput) -> Result<RecordBatch, String> {
    let n = output.n_records;

    // When n == 0 the C library returns NULL array pointers. from_raw_parts
    // requires non-null even for zero-length slices, so return empty batch.
    if n == 0 {
        let schema = Arc::new(output_schema());
        return RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(Vec::<&str>::new())),
                Arc::new(UInt16Array::from(Vec::<u16>::new())),
                Arc::new(StringArray::from(Vec::<&str>::new())),
                Arc::new(Int64Array::from(Vec::<i64>::new())),
                Arc::new(Int64Array::from(Vec::<i64>::new())),
                Arc::new(UInt8Array::from(Vec::<u8>::new())),
                Arc::new(StringArray::from(Vec::<&str>::new())),
                Arc::new(StringArray::from(Vec::<&str>::new())),
                Arc::new(Int64Array::from(Vec::<i64>::new())),
                Arc::new(Int64Array::from(Vec::<i64>::new())),
                Arc::new(Int32Builder::new().finish()),
                Arc::new(Int32Builder::new().finish()),
                Arc::new(Int32Builder::new().finish()),
                Arc::new(Int32Builder::new().finish()),
                Arc::new(Int32Builder::new().finish()),
                Arc::new(Int32Builder::new().finish()),
                Arc::new(Int32Builder::new().finish()),
                Arc::new(Int32Builder::new().finish()),
                Arc::new(StringBuilder::new().finish()),
                Arc::new(StringBuilder::new().finish()),
                Arc::new(StringBuilder::new().finish()),
            ],
        )
        .map_err(|e| format!("Failed to create empty Arrow RecordBatch: {e}"));
    }

    let qname_ptrs = std::slice::from_raw_parts(output.qname, n);
    let flags = std::slice::from_raw_parts(output.flag, n);
    let rname_ptrs = std::slice::from_raw_parts(output.rname, n);
    let pos = std::slice::from_raw_parts(output.pos, n);
    let mapq = std::slice::from_raw_parts(output.mapq, n);
    let cigar_ptrs = std::slice::from_raw_parts(output.cigar, n);
    let rnext_ptrs = std::slice::from_raw_parts(output.rnext, n);
    let pnext = std::slice::from_raw_parts(output.pnext, n);
    let tlen = std::slice::from_raw_parts(output.tlen, n);

    // Mandatory string columns
    let read_ids: Vec<&str> = qname_ptrs
        .iter()
        .map(|&p| {
            if p.is_null() {
                ""
            } else {
                CStr::from_ptr(p).to_str().unwrap_or("")
            }
        })
        .collect();

    let references: Vec<&str> = rname_ptrs
        .iter()
        .map(|&p| {
            if p.is_null() {
                "*"
            } else {
                CStr::from_ptr(p).to_str().unwrap_or("*")
            }
        })
        .collect();

    let cigars: Vec<&str> = cigar_ptrs
        .iter()
        .map(|&p| {
            if p.is_null() {
                "*"
            } else {
                CStr::from_ptr(p).to_str().unwrap_or("*")
            }
        })
        .collect();

    let mate_refs: Vec<&str> = rnext_ptrs
        .iter()
        .map(|&p| {
            if p.is_null() {
                "*"
            } else {
                CStr::from_ptr(p).to_str().unwrap_or("*")
            }
        })
        .collect();

    // flags: i32 -> u16
    let flags_u16: Vec<u16> = flags.iter().map(|&f| f as u16).collect();

    // stop_position: 1-based inclusive end on the reference. 0 when unmapped
    // (pos == 0 OR the unmapped flag is set OR cigar == "*"). Derived once
    // here so downstream coverage filters don't have to re-parse CIGAR.
    let stop_positions: Vec<i64> = (0..n)
        .map(|i| {
            if pos[i] == 0 || (flags_u16[i] & SAM_FLAG_UNMAPPED) != 0 || cigars[i] == "*" {
                0
            } else {
                pos[i] + cigar_reference_length(cigars[i]) - 1
            }
        })
        .collect();

    // Nullable integer tags
    let tag_as_col = build_nullable_i32_tag(output.tag_as, n, None);
    let tag_xs_col = build_nullable_i32_tag(output.tag_xs, n, Some(i32::MIN));
    let tag_ys_col = build_nullable_i32_tag(output.tag_ys, n, Some(i32::MIN));
    let tag_xn_col = build_unmapped_aware_i32_tag(output.tag_xn, n, &flags_u16);
    let tag_xm_col = build_unmapped_aware_i32_tag(output.tag_xm, n, &flags_u16);
    let tag_xo_col = build_unmapped_aware_i32_tag(output.tag_xo, n, &flags_u16);
    let tag_xg_col = build_unmapped_aware_i32_tag(output.tag_xg, n, &flags_u16);
    let tag_nm_col = build_nullable_i32_tag(output.tag_nm, n, None);

    // Nullable string tags
    let tag_yt_col = build_nullable_string_tag(output.tag_yt, n);
    let tag_md_col = build_nullable_string_tag(output.tag_md, n);

    // tag_sa: always NULL — bowtie2 never emits SA. Stub for parity with
    // miint's prior 21-column HTSlib-based schema.
    let tag_sa_col = {
        let mut b = StringBuilder::with_capacity(n, 0);
        for _ in 0..n {
            b.append_null();
        }
        b.finish()
    };

    let schema = Arc::new(output_schema());
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(read_ids)),
            Arc::new(UInt16Array::from(flags_u16)),
            Arc::new(StringArray::from(references)),
            Arc::new(Int64Array::from(pos.to_vec())),
            Arc::new(Int64Array::from(stop_positions)),
            Arc::new(UInt8Array::from(mapq.to_vec())),
            Arc::new(StringArray::from(cigars)),
            Arc::new(StringArray::from(mate_refs)),
            Arc::new(Int64Array::from(pnext.to_vec())),
            Arc::new(Int64Array::from(tlen.to_vec())),
            Arc::new(tag_as_col),
            Arc::new(tag_xs_col),
            Arc::new(tag_ys_col),
            Arc::new(tag_xn_col),
            Arc::new(tag_xm_col),
            Arc::new(tag_xo_col),
            Arc::new(tag_xg_col),
            Arc::new(tag_nm_col),
            Arc::new(tag_yt_col),
            Arc::new(tag_md_col),
            Arc::new(tag_sa_col),
        ],
    )
    .map_err(|e| format!("Failed to create Arrow RecordBatch: {e}"))
}

/// Build a nullable Int32 Arrow array from a C int32_t* pointer.
/// If the pointer is null, the entire column is null.
/// If `per_record_sentinel` is Some(val), individual elements equal to val
/// are treated as null.
unsafe fn build_nullable_i32_tag(
    ptr: *const i32,
    n: usize,
    per_record_sentinel: Option<i32>,
) -> Int32Array {
    let mut builder = Int32Builder::with_capacity(n);
    if ptr.is_null() {
        for _ in 0..n {
            builder.append_null();
        }
    } else {
        let vals = std::slice::from_raw_parts(ptr, n);
        for &v in vals {
            if per_record_sentinel == Some(v) {
                builder.append_null();
            } else {
                builder.append_value(v);
            }
        }
    }
    builder.finish()
}

/// Build a nullable Int32 Arrow array from a C int32_t* pointer, mapping
/// values to NULL when the corresponding SAM flag has the unmapped bit
/// (0x4) set. Used for tags that bowtie2 stores as 0 on unaligned records
/// (`XN`/`XM`/`XO`/`XG`) — we re-NULL those to match HTSlib semantics so
/// downstream SQL `IS NULL` filters behave like miint's prior pipeline.
/// A NULL pointer still maps to an all-null column.
unsafe fn build_unmapped_aware_i32_tag(ptr: *const i32, n: usize, flags: &[u16]) -> Int32Array {
    let mut builder = Int32Builder::with_capacity(n);
    if ptr.is_null() {
        for _ in 0..n {
            builder.append_null();
        }
    } else {
        // Load-bearing: `flags[i]` below would panic if shorter than n.
        // All current call sites pass the flags slice derived from the same
        // n at line 880, but lock the contract so a future copy-paste
        // doesn't silently violate it.
        debug_assert_eq!(
            flags.len(),
            n,
            "build_unmapped_aware_i32_tag: flags slice must have length n"
        );
        let vals = std::slice::from_raw_parts(ptr, n);
        for (i, &v) in vals.iter().enumerate() {
            if (flags[i] & SAM_FLAG_UNMAPPED) != 0 {
                builder.append_null();
            } else {
                builder.append_value(v);
            }
        }
    }
    builder.finish()
}

/// Build a nullable Utf8 Arrow array from a C char** pointer.
/// If the pointer is null, the entire column is null.
/// Individual null element pointers are treated as null values.
unsafe fn build_nullable_string_tag(ptr: *const *const c_char, n: usize) -> StringArray {
    let mut builder = StringBuilder::with_capacity(n, n * 8);
    if ptr.is_null() {
        for _ in 0..n {
            builder.append_null();
        }
    } else {
        let ptrs = std::slice::from_raw_parts(ptr, n);
        for &p in ptrs {
            if p.is_null() {
                builder.append_null();
            } else {
                builder.append_value(CStr::from_ptr(p).to_str().unwrap_or(""));
            }
        }
    }
    builder.finish()
}

// ---------------------------------------------------------------------------
// GplTool implementation
// ---------------------------------------------------------------------------

impl GplTool for Bowtie2AlignTool {
    fn name(&self) -> &str {
        "bowtie2-align"
    }

    fn version(&self) -> String {
        BOWTIE2_VERSION.to_string()
    }

    fn schema_version(&self) -> u32 {
        2
    }

    fn describe(&self) -> ToolDescription {
        ToolDescription {
            name: "bowtie2-align",
            version: self.version(),
            schema_version: self.schema_version(),
            // v3: added `mismatch_penalty_min` config param (two-value --mp
            // MAX,MIN; bt2 C API commit 3a6ba62).
            // v4: exposed `lowseeds`, `no_exact_upfront`, `no_1mm_upfront`,
            // `deterministic_seeds` config params (bt2 C API v0.4, commit
            // d35e377).
            // v5: exposed `memory_mapped` (--mm) as a caller-controllable knob
            // (default true), reversing its prior implicit-only status. Lets a
            // diagnostic run toggle mmap to contrast the page-fault/RSS profile.
            // schema_version unchanged throughout — no output columns affected.
            // v6: --describe lists the output by label (`outputs`).
            describe_version: 6,
            description: "Short read alignment against a bowtie2 index",
            config_params: vec![
                // Core
                ConfigParam {
                    name: "index_path",
                    param_type: "string",
                    default: serde_json::json!(null),
                    description: "Filesystem path to bowtie2 index basename (required)",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "seed",
                    param_type: "integer",
                    default: serde_json::json!(0),
                    description: "Random seed for reproducibility",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "nthreads",
                    param_type: "integer",
                    default: serde_json::json!(1),
                    description: "Number of alignment threads (>= 1)",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "preset",
                    param_type: "string",
                    default: serde_json::json!("sensitive"),
                    description: "Alignment preset (sensitivity/speed tradeoff)",
                    allowed_values: [
                        "very-fast",
                        "fast",
                        "sensitive",
                        "very-sensitive",
                        "very-fast-local",
                        "fast-local",
                        "sensitive-local",
                        "very-sensitive-local",
                    ]
                    .map(Into::into)
                    .to_vec(),
                },
                ConfigParam {
                    name: "local_align",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Local alignment mode; overrides preset's local flag when set explicitly",
                    allowed_values: vec![],
                },
                // Reporting
                ConfigParam {
                    name: "k",
                    param_type: "integer",
                    default: serde_json::json!(0),
                    description: "Report up to k alignments per read; 0 = default (1)",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "report_all",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Report all alignments",
                    allowed_values: vec![],
                },
                // Trimming
                ConfigParam {
                    name: "trim5",
                    param_type: "integer",
                    default: serde_json::json!(0),
                    description: "Trim N bases from 5' end of each read",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "trim3",
                    param_type: "integer",
                    default: serde_json::json!(0),
                    description: "Trim N bases from 3' end of each read",
                    allowed_values: vec![],
                },
                // Scoring
                ConfigParam {
                    name: "match_bonus",
                    param_type: "integer",
                    default: serde_json::json!(null),
                    description: "Match bonus (--ma); null = mode-dependent default",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "mismatch_penalty",
                    param_type: "integer",
                    default: serde_json::json!(null),
                    description: "Max mismatch penalty (--mp arg1, the MAX of MAX,MIN); \
                                  null = mode-dependent default",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "mismatch_penalty_min",
                    param_type: "integer",
                    default: serde_json::json!(null),
                    description: "Min mismatch penalty (--mp arg2, the MIN of MAX,MIN); \
                                  pairs with mismatch_penalty. Set both equal for a \
                                  symmetric penalty (e.g. 1,1). null = mode-dependent default",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "n_penalty",
                    param_type: "integer",
                    default: serde_json::json!(null),
                    description: "Ambiguous character penalty (--np); null = mode-dependent default",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "read_gap_open",
                    param_type: "integer",
                    default: serde_json::json!(null),
                    description: "Read gap open penalty (--rdg arg1); null = default",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "read_gap_extend",
                    param_type: "integer",
                    default: serde_json::json!(null),
                    description: "Read gap extend penalty (--rdg arg2); null = default",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "ref_gap_open",
                    param_type: "integer",
                    default: serde_json::json!(null),
                    description: "Reference gap open penalty (--rfg arg1); null = default",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "ref_gap_extend",
                    param_type: "integer",
                    default: serde_json::json!(null),
                    description: "Reference gap extend penalty (--rfg arg2); null = default",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "score_min",
                    param_type: "string",
                    default: serde_json::json!(null),
                    description: "Min acceptable alignment score function (--score-min), e.g. \"L,-0.6,-0.6\"",
                    allowed_values: vec![],
                },
                // Paired-end
                ConfigParam {
                    name: "min_insert",
                    param_type: "integer",
                    default: serde_json::json!(null),
                    description: "Minimum fragment length for paired-end (--minins); null = default",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "max_insert",
                    param_type: "integer",
                    default: serde_json::json!(null),
                    description: "Maximum fragment length for paired-end (--maxins); null = default",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "mate_orientation",
                    param_type: "string",
                    default: serde_json::json!("fr"),
                    description: "Expected mate pair orientation",
                    allowed_values: ["fr", "rf", "ff"].map(Into::into).to_vec(),
                },
                ConfigParam {
                    name: "no_mixed",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Suppress unpaired alignments for paired reads",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "no_discordant",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Suppress discordant pair alignments",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "dovetail",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Allow dovetail mate overlap",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "no_contain",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Disallow one mate entirely containing the other",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "no_overlap",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Disallow any mate overlap",
                    allowed_values: vec![],
                },
                // Strand
                ConfigParam {
                    name: "nofw",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Do not align forward strand",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "norc",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Do not align reverse complement strand",
                    allowed_values: vec![],
                },
                // Effort
                ConfigParam {
                    name: "seed_mismatches",
                    param_type: "integer",
                    default: serde_json::json!(null),
                    description: "Max seed mismatches, 0 or 1 (-N); null = preset-dependent",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "seed_length",
                    param_type: "integer",
                    default: serde_json::json!(null),
                    description: "Seed substring length, 1-32 (-L); null = preset-dependent",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "max_dp_failures",
                    param_type: "integer",
                    default: serde_json::json!(null),
                    description: "Max consecutive extend failures (-D); null = preset-dependent",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "max_seed_rounds",
                    param_type: "integer",
                    default: serde_json::json!(null),
                    description: "Max seed rounds (-R); null = preset-dependent",
                    allowed_values: vec![],
                },
                // Effort / seeding (bt2 C API v0.4)
                ConfigParam {
                    name: "lowseeds",
                    param_type: "string",
                    default: serde_json::json!(null),
                    description: "Discard seeds whose reference (suffix-array) range exceeds a \
                                  threshold (-l/--lowseeds); null = no cut. Passed through \
                                  verbatim, honoring an optional suffix: bare = absolute count, \
                                  '%' = /100, 'm' = /1000, 'n' = /1000000 of the reference",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "no_exact_upfront",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Disable the exact end-to-end alignment attempt before \
                                  multiseed (--no-exact-upfront)",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "no_1mm_upfront",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Disable the 1-mismatch end-to-end alignment attempt before \
                                  multiseed (--no-1mm-upfront)",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "deterministic_seeds",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Reproducible seed selection: disable random subsampling of \
                                  low-quality seed ranges (-d/--deterministic-seeds). Requires \
                                  report_all, no_exact_upfront, and no_1mm_upfront all set, and \
                                  is incompatible with k; the adapter rejects invalid combinations",
                    allowed_values: vec![],
                },
                // SAM output
                ConfigParam {
                    name: "no_unal",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Suppress unaligned reads in output",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "xeq",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Use =/X in CIGAR instead of M",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "rg_id",
                    param_type: "string",
                    default: serde_json::json!(null),
                    description: "Read group ID (--rg-id)",
                    allowed_values: vec![],
                },
                // Other
                ConfigParam {
                    name: "ignore_quals",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Treat all quality scores as Phred 30",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "reorder",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Preserve input read order in output",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "verbose",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Write tool log output to stderr for diagnostics",
                    allowed_values: vec![],
                },
                // Index loading
                ConfigParam {
                    name: "memory_mapped",
                    param_type: "boolean",
                    default: serde_json::json!(MEMORY_MAPPED_DEFAULT),
                    description: MEMORY_MAPPED_DESCRIPTION,
                    allowed_values: vec![],
                },
            ],
            input_schema: vec![
                FieldDescription {
                    name: "read_id",
                    arrow_type: "Utf8",
                    nullable: false,
                    description: "Read identifier",
                },
                FieldDescription {
                    name: "sequence1",
                    arrow_type: "Utf8",
                    nullable: false,
                    description: "Mate 1 (or unpaired) DNA sequence",
                },
                FieldDescription {
                    name: "sequence2",
                    arrow_type: "Utf8",
                    nullable: true,
                    description: "Mate 2 sequence; absence or all-null = single-end",
                },
                FieldDescription {
                    name: "qual1",
                    arrow_type: "Utf8",
                    nullable: true,
                    description: "Mate 1 Phred+33 quality string; null = FASTA (default quality)",
                },
                FieldDescription {
                    name: "qual2",
                    arrow_type: "Utf8",
                    nullable: true,
                    description: "Mate 2 quality string; null = FASTA",
                },
            ],
            outputs: vec![ALIGNMENTS],
            response_metadata: vec![
                FieldDescription {
                    name: "n_reads",
                    arrow_type: "integer",
                    nullable: false,
                    description: "Total reads processed",
                },
                FieldDescription {
                    name: "n_aligned",
                    arrow_type: "integer",
                    nullable: false,
                    description: "Reads with at least one alignment",
                },
                FieldDescription {
                    name: "n_unaligned",
                    arrow_type: "integer",
                    nullable: false,
                    description: "Reads with no alignment",
                },
                FieldDescription {
                    name: "n_aligned_concordant",
                    arrow_type: "integer",
                    nullable: false,
                    description: "Concordant pairs (paired-end only)",
                },
                FieldDescription {
                    name: "elapsed_ms",
                    arrow_type: "integer",
                    nullable: false,
                    description: "Wall-clock time in milliseconds",
                },
            ],
        }
    }

    fn execute(
        &self,
        config: &serde_json::Value,
        input: Vec<RecordBatch>,
    ) -> Result<ToolOutput, String> {
        // The config, then the input's columns and nulls, are checked before
        // the context is made; a NUL byte is found when `align` converts the
        // reads
        let bt2_config = build_config(config)?;
        let reads = Self::reads(&input)?;
        drop(input);
        Bowtie2StreamingContext::create(bt2_config)?.align(&reads)
    }

    fn create_streaming_context(
        &self,
        config: &serde_json::Value,
    ) -> Result<Option<Box<dyn StreamingContext>>, String> {
        Ok(Some(Box::new(Bowtie2StreamingContext::open(config)?)))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{
        assert_outputs_described, build_index, outputs_of, rows_tsv, scratch_dir, simulated_reads,
        simulated_reference,
    };
    use crate::tools::bowtie2_build::{
        bt2_build_config_init, bt2_build_create, bt2_build_destroy, bt2_build_run, Bt2BuildConfig,
        Bt2BuildStats,
    };

    /// Every knob is parsed strictly, before the input is read or the context opened.
    #[test]
    fn test_every_knob_is_parsed_strictly() {
        let execute = |c: &serde_json::Value| Bowtie2AlignTool.execute(c, vec![]).map(|_| ());
        let open = |c: &serde_json::Value| Bowtie2AlignTool.create_streaming_context(c).map(|_| ());
        crate::test_util::assert_config_strict(
            &Bowtie2AlignTool.describe(),
            serde_json::json!({"index_path": "/nonexistent/index"}),
            &[&execute, &open],
        );
    }

    // -- Test input helpers --

    fn make_single_end_input(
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

    fn make_paired_end_input(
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

    /// The result and the alignments of a successful run.
    fn alignments_of(output: ToolOutput) -> (serde_json::Value, RecordBatch) {
        let (result, [alignments]) = outputs_of(output, [ALIGNMENTS.label]);
        (result, alignments)
    }

    // -- Test fixture: build a tiny bowtie2 index --

    /// Synthetic 200bp reference for test alignments.
    const TEST_REF: &str = "ACGTACGTACGTACGTACGTACGTACGTACGTACGTACGTACGTACGTACGT\
TGCATGCATGCATGCATGCATGCATGCATGCATGCATGCATGCATGCATGCA\
AAACCCGGGTTTAAACCCGGGTTTAAACCCGGGTTTAAACCCGGGTTTAAACCG\
GCTAGCTAGCTAGCTAGCTAGCTAGCTAGCTAGCTAGCTAGCTAGCTAGCTAG";

    fn build_test_index() -> (tempfile::TempDir, String) {
        build_test_index_with_ref(TEST_REF)
    }

    fn build_test_index_with_ref(ref_seq: &str) -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().expect("Failed to create temp dir");
        let ref_path = dir.path().join("ref.fa");
        std::fs::write(&ref_path, format!(">ref1\n{ref_seq}\n"))
            .expect("Failed to write test reference");

        let index_prefix = dir.path().join("idx").to_string_lossy().into_owned();

        let ref_path_c = CString::new(ref_path.to_str().unwrap()).unwrap();
        let output_base_c = CString::new(index_prefix.as_str()).unwrap();
        let ref_ptrs: [*const c_char; 1] = [ref_path_c.as_ptr()];

        unsafe {
            let mut config: Bt2BuildConfig = std::mem::zeroed();
            bt2_build_config_init(&mut config);
            config.ref_paths = ref_ptrs.as_ptr();
            config.n_ref_paths = 1;
            config.output_base = output_base_c.as_ptr();
            config.quiet = 1;

            let mut error_code: c_int = 0;
            let ctx = bt2_build_create(&config, &mut error_code);
            assert!(
                !ctx.is_null(),
                "bt2_build_create failed with error code {error_code}"
            );

            let mut stats: Bt2BuildStats = std::mem::zeroed();
            let rc = bt2_build_run(ctx, &mut stats);
            assert_eq!(rc, BT2_OK, "bt2_build_run failed");

            bt2_build_destroy(ctx);
        }

        (dir, index_prefix)
    }

    // ---------------------------------------------------------------
    // ABI size checks
    // ---------------------------------------------------------------

    #[test]
    fn test_config_struct_abi_size() {
        let mut config: Bt2AlignConfig = unsafe { std::mem::zeroed() };
        unsafe { bt2_align_config_init(&mut config) };
        assert_eq!(
            config.struct_size,
            std::mem::size_of::<Bt2AlignConfig>(),
            "ABI mismatch: Rust Bt2AlignConfig ({} bytes) vs C bt2_align_config_t ({} bytes). \
             Check field types and padding against ext/bowtie2/bt2_api.h.",
            std::mem::size_of::<Bt2AlignConfig>(),
            config.struct_size,
        );
    }

    #[test]
    fn test_input_struct_abi_size() {
        let mut input: Bt2Input = unsafe { std::mem::zeroed() };
        unsafe { bt2_input_init(&mut input) };
        assert_eq!(
            input.struct_size,
            std::mem::size_of::<Bt2Input>(),
            "ABI mismatch: Rust Bt2Input ({} bytes) vs C bt2_input_t ({} bytes). \
             Check field types and padding against ext/bowtie2/bt2_api.h.",
            std::mem::size_of::<Bt2Input>(),
            input.struct_size,
        );
    }

    #[test]
    fn test_output_struct_abi_size() {
        let (_dir, index_prefix) = build_test_index();

        let read_seq = &TEST_REF[10..37];
        let read_qual = &"I".repeat(27);

        let batch = make_single_end_input(&["r1"], &[read_seq], &[Some(read_qual)]);

        let tool = Bowtie2AlignTool;
        let config = serde_json::json!({"index_path": index_prefix, "seed": 42});
        tool.execute(&config, vec![batch])
            .expect("Alignment failed");

        // The struct_size check happens inside execute() implicitly via
        // soa_to_record_batch reading the output. But we also verify it
        // directly by running the C API and checking the returned struct.
        let index_path_c = CString::new(index_prefix.as_str()).unwrap();
        let name_c = CString::new("r1").unwrap();
        let seq_c = CString::new(read_seq).unwrap();
        let qual_c = CString::new(read_qual.as_str()).unwrap();
        let name_ptrs = [name_c.as_ptr()];
        let seq_ptrs = [seq_c.as_ptr()];
        let qual_ptrs = [qual_c.as_ptr()];

        unsafe {
            let mut cfg: Bt2AlignConfig = std::mem::zeroed();
            bt2_align_config_init(&mut cfg);
            cfg.index_path = index_path_c.as_ptr();
            cfg.quiet = 1;

            let mut err: c_int = 0;
            let ctx = bt2_align_create(&cfg, &mut err);
            assert!(!ctx.is_null());

            let mut input: Bt2Input = std::mem::zeroed();
            bt2_input_init(&mut input);
            input.names = name_ptrs.as_ptr();
            input.seqs = seq_ptrs.as_ptr();
            input.quals = qual_ptrs.as_ptr();
            input.n_reads = 1;

            let mut output: *mut Bt2AlignOutput = ptr::null_mut();
            let rc = bt2_align_run(ctx, &input, &mut output, ptr::null_mut());
            assert_eq!(rc, BT2_OK);
            assert!(!output.is_null());

            assert_eq!(
                (*output).struct_size,
                std::mem::size_of::<Bt2AlignOutput>(),
                "ABI mismatch: Rust Bt2AlignOutput ({} bytes) vs C bt2_align_output_t ({} bytes). \
                 Check field types and padding against ext/bowtie2/bt2_api.h.",
                std::mem::size_of::<Bt2AlignOutput>(),
                (*output).struct_size,
            );

            bt2_align_output_free(output);
            bt2_align_destroy(ctx);
        }
    }

    // ---------------------------------------------------------------
    // Output schema
    // ---------------------------------------------------------------

    #[test]
    fn test_output_schema_field_count_and_types() {
        let schema = output_schema();
        assert_eq!(schema.fields().len(), 21);

        assert_eq!(
            schema.field_with_name("read_id").unwrap().data_type(),
            &DataType::Utf8
        );
        assert!(!schema.field_with_name("read_id").unwrap().is_nullable());

        assert_eq!(
            schema.field_with_name("flags").unwrap().data_type(),
            &DataType::UInt16
        );
        assert_eq!(
            schema.field_with_name("mapq").unwrap().data_type(),
            &DataType::UInt8
        );
        assert_eq!(
            schema.field_with_name("position").unwrap().data_type(),
            &DataType::Int64
        );

        // stop_position: non-null Int64, sibling of `position`.
        let stop = schema.field_with_name("stop_position").unwrap();
        assert_eq!(stop.data_type(), &DataType::Int64);
        assert!(!stop.is_nullable());

        assert_eq!(
            schema.field_with_name("tag_as").unwrap().data_type(),
            &DataType::Int32
        );
        assert!(schema.field_with_name("tag_as").unwrap().is_nullable());
        assert!(schema.field_with_name("tag_yt").unwrap().is_nullable());

        // v0.3 tag columns — all Int32 nullable.
        for name in ["tag_ys", "tag_xn", "tag_xm", "tag_xo", "tag_xg"] {
            let f = schema.field_with_name(name).unwrap();
            assert_eq!(f.data_type(), &DataType::Int32, "{name} should be Int32");
            assert!(f.is_nullable(), "{name} should be nullable");
        }

        // tag_sa: always-null Utf8 stub for schema parity.
        let sa = schema.field_with_name("tag_sa").unwrap();
        assert_eq!(sa.data_type(), &DataType::Utf8);
        assert!(sa.is_nullable());

        // seq and qual are NOT in the output schema
        assert!(schema.field_with_name("seq").is_err());
        assert!(schema.field_with_name("qual").is_err());
    }

    #[test]
    fn test_cigar_reference_length() {
        // "*" sentinel
        assert_eq!(cigar_reference_length("*"), 0);
        assert_eq!(cigar_reference_length(""), 0);
        // Pure match: 50M consumes 50 ref bases
        assert_eq!(cigar_reference_length("50M"), 50);
        // Insert is read-only, doesn't advance ref
        assert_eq!(cigar_reference_length("10M5I10M"), 20);
        // Deletion consumes ref
        assert_eq!(cigar_reference_length("10M5D10M"), 25);
        // Soft/hard clip don't consume ref
        assert_eq!(cigar_reference_length("5S40M5H"), 40);
        // Equal / mismatch are ref-consuming
        assert_eq!(cigar_reference_length("10=5X10="), 25);
        // Skip (N) is ref-consuming (intron)
        assert_eq!(cigar_reference_length("10M100N10M"), 120);
        // Unknown op falls back to 0 (defensive)
        assert_eq!(cigar_reference_length("10M5Z10M"), 0);
        // Trailing digits with no terminating op = malformed → 0,
        // not a silent partial total of the leading run.
        assert_eq!(cigar_reference_length("10M5"), 0);
        assert_eq!(cigar_reference_length("42"), 0);
    }

    // ---------------------------------------------------------------
    // Config mapping
    // ---------------------------------------------------------------

    #[test]
    fn test_config_defaults() {
        let config_json = serde_json::json!({"index_path": "/tmp/test"});
        let (bt2, _cstrings) = build_config(&config_json).unwrap();
        assert_eq!(bt2.nthreads, 1);
        assert_eq!(bt2.seed, 0);
        assert_eq!(bt2.preset, BT2_PRESET_SENSITIVE);
        assert_eq!(bt2.local_align, 0);
        assert_eq!(bt2.match_bonus, -1);
        assert_eq!(bt2.mismatch_penalty, -1);
        assert_eq!(bt2.quiet, 1);
    }

    #[test]
    fn test_config_custom_values() {
        let config_json = serde_json::json!({
            "index_path": "/tmp/test",
            "preset": "very-sensitive-local",
            "k": 5,
            "trim5": 10,
            "seed": 42,
        });
        let (bt2, _cstrings) = build_config(&config_json).unwrap();
        assert_eq!(bt2.preset, BT2_PRESET_VERY_SENSITIVE);
        assert_eq!(bt2.local_align, 1);
        assert_eq!(bt2.k, 5);
        assert_eq!(bt2.trim5, 10);
        assert_eq!(bt2.seed, 42);
    }

    /// In a build with threads, `nthreads` is passed on.
    #[cfg(any(not(target_os = "emscripten"), target_feature = "atomics"))]
    #[test]
    fn test_config_nthreads() {
        let config_json = serde_json::json!({"index_path": "/tmp/test", "nthreads": 4});
        let (bt2, _cstrings) = build_config(&config_json).unwrap();
        assert_eq!(bt2.nthreads, 4);
    }

    /// A WebAssembly build without threads refuses `nthreads` above 1,
    /// naming the knob, rather than align on one thread.
    #[cfg(all(target_os = "emscripten", not(target_feature = "atomics")))]
    #[test]
    fn test_config_nthreads_above_one_refused_without_threads() {
        let config_json = serde_json::json!({"index_path": "/tmp/test", "nthreads": 2});
        let Err(err) = build_config(&config_json) else {
            panic!("nthreads=2 accepted");
        };
        assert!(
            err.contains("nthreads") && err.contains("WebAssembly"),
            "expected the knob and the build named, got: {err}"
        );
    }

    /// `nthreads` below 1 is refused, naming the knob, before a context is
    /// created; so is one outside C int, which would wrap (2^32 + 1 to 1).
    #[test]
    fn test_config_nthreads_out_of_range_refused() {
        for v in [0, -1, (1_i64 << 32) + 1] {
            let config_json = serde_json::json!({"index_path": "/tmp/test", "nthreads": v});
            match build_config(&config_json) {
                Ok(_) => panic!("nthreads={v} accepted"),
                Err(err) => assert!(err.contains("nthreads"), "nthreads={v}: {err}"),
            }
        }
    }

    /// Every integer knob `describe()` lists is read as an integer of the
    /// C field's width: a value that does not fit (2^32 + 1 would wrap to
    /// one) or is not an integer is refused, naming the knob, not wrapped
    /// or ignored. `seed` is 64-bit.
    #[test]
    fn test_config_integer_knobs_refuse_other_values() {
        let params = Bowtie2AlignTool.describe().config_params;
        let integers: Vec<&str> = (params.iter())
            .filter(|p| p.param_type == "integer")
            .map(|p| p.name)
            .collect();
        assert_eq!(integers.len(), 19);
        for knob in integers {
            let mut refused = vec![serde_json::json!("4"), serde_json::json!(2.5)];
            if knob != "seed" {
                refused.push(serde_json::json!((1_i64 << 32) + 1));
            }
            for v in refused {
                let mut config_json = serde_json::json!({"index_path": "/tmp/test"});
                config_json[knob] = v.clone();
                match build_config(&config_json) {
                    Ok(_) => panic!("{knob}={v} accepted"),
                    Err(err) => assert!(err.contains(knob), "{knob}={v}: {err}"),
                }
            }
        }
    }

    #[test]
    fn test_config_missing_index_path() {
        let config_json = serde_json::json!({});
        let result = build_config(&config_json);
        assert!(result.is_err());
        let err = result.err().unwrap();
        assert!(
            err.contains("index_path"),
            "Expected index_path error, got: {err}"
        );
    }

    #[test]
    fn test_config_mismatch_penalty_max_alone_below_min_rejected() {
        // `mismatch_penalty` (MAX) alone with MAX < 2 defaults MIN to 2, so
        // MIN > MAX — which bowtie2 rejects. Catch it at config-build time with
        // a knob-named message rather than letting it reach the C library.
        for v in [0, 1] {
            let config_json =
                serde_json::json!({"index_path": "target/scratch/idx", "mismatch_penalty": v});
            let result = build_config(&config_json);
            assert!(
                result.is_err(),
                "Expected mismatch_penalty={v} (alone) to be rejected"
            );
            let err = result.err().unwrap();
            assert!(
                err.contains("MIN") && err.contains("MAX") && err.contains("mismatch_penalty_min"),
                "Expected MIN/MAX/knob error, got: {err}"
            );
        }
    }

    #[test]
    fn test_config_mismatch_penalty_symmetric_pair_accepted() {
        // woltka's `--mp 1,1`: both halves set equal => MIN == MAX, valid.
        let config_json = serde_json::json!({
            "index_path": "target/scratch/idx",
            "mismatch_penalty": 1,
            "mismatch_penalty_min": 1,
        });
        let (bt2, _cstrings) = build_config(&config_json).unwrap();
        assert_eq!(bt2.mismatch_penalty, 1);
        assert_eq!(bt2.mismatch_penalty_min, 1);
    }

    /// Native only: a WebAssembly build has no memory-mapped index (the
    /// next tests).
    #[cfg(not(target_os = "emscripten"))]
    #[test]
    fn test_config_memory_mapped_knob() {
        // --mm (memory-mapped index) is a caller-controllable knob defaulting to
        // true. Omitted => 1 (preserves the historical always-on behavior);
        // explicit true/false map to 1/0.
        let omitted = serde_json::json!({"index_path": "target/scratch/idx"});
        let (bt2, _c) = build_config(&omitted).unwrap();
        assert_eq!(
            bt2.memory_mapped, 1,
            "memory_mapped must default to 1 (--mm on) when the knob is omitted"
        );

        let on = serde_json::json!({"index_path": "target/scratch/idx", "memory_mapped": true});
        let (bt2_on, _c) = build_config(&on).unwrap();
        assert_eq!(bt2_on.memory_mapped, 1, "memory_mapped:true must map to 1");

        let off = serde_json::json!({"index_path": "target/scratch/idx", "memory_mapped": false});
        let (bt2_off, _c) = build_config(&off).unwrap();
        assert_eq!(
            bt2_off.memory_mapped, 0,
            "memory_mapped:false must map to 0"
        );
    }

    #[cfg(not(target_os = "emscripten"))]
    #[test]
    fn test_describe_memory_mapped_param() {
        // The knob is advertised as a boolean defaulting to true.
        let desc = Bowtie2AlignTool.describe();
        let p = desc
            .config_params
            .iter()
            .find(|p| p.name == "memory_mapped")
            .expect("describe() must advertise the memory_mapped config param");
        assert_eq!(p.param_type, "boolean");
        assert_eq!(p.default, serde_json::json!(true));
    }

    /// A WebAssembly build of bowtie2 has no memory-mapped index (it is
    /// built without `BOWTIE_MM`): there `memory_mapped` defaults to false,
    /// `--describe` says so and why, and `true` is refused, naming the knob.
    #[cfg(target_os = "emscripten")]
    #[test]
    fn test_memory_mapped_off_in_webassembly() {
        let omitted = serde_json::json!({"index_path": "target/scratch/idx"});
        let (bt2, _c) = build_config(&omitted).unwrap();
        assert_eq!(bt2.memory_mapped, 0);
        let off = serde_json::json!({"index_path": "target/scratch/idx", "memory_mapped": false});
        let (bt2, _c) = build_config(&off).unwrap();
        assert_eq!(bt2.memory_mapped, 0);
        let on = serde_json::json!({"index_path": "target/scratch/idx", "memory_mapped": true});
        let Err(err) = build_config(&on) else {
            panic!("memory_mapped=true accepted");
        };
        assert!(
            err.contains("memory_mapped") && err.contains("WebAssembly"),
            "expected the knob and the build named, got: {err}"
        );

        let desc = Bowtie2AlignTool.describe();
        let p = (desc.config_params.iter())
            .find(|p| p.name == "memory_mapped")
            .unwrap();
        assert_eq!(p.default, serde_json::json!(false));
        assert!(p.description.contains("WebAssembly"), "{}", p.description);
    }

    #[test]
    fn test_config_v04_seeding_knobs_parsed() {
        let config_json = serde_json::json!({
            "index_path": "target/scratch/idx",
            "lowseeds": "1.5%",
            "no_exact_upfront": true,
            "no_1mm_upfront": true,
        });
        let (bt2, _cstrings) = build_config(&config_json).unwrap();
        assert!(!bt2.lowseeds.is_null(), "lowseeds should be set");
        assert_eq!(
            unsafe { CStr::from_ptr(bt2.lowseeds) }.to_str().unwrap(),
            "1.5%"
        );
        assert_eq!(bt2.no_exact_upfront, 1);
        assert_eq!(bt2.no_1mm_upfront, 1);
        // Defaults when absent.
        let (bt2d, _c) =
            build_config(&serde_json::json!({"index_path": "target/scratch/idx"})).unwrap();
        assert!(bt2d.lowseeds.is_null());
        assert_eq!(bt2d.no_exact_upfront, 0);
        assert_eq!(bt2d.no_1mm_upfront, 0);
        assert_eq!(bt2d.deterministic_seeds, 0);
    }

    #[test]
    fn test_config_deterministic_seeds_valid_combo_accepted() {
        // The reproducible-seeds path: -d with -a and both upfront-disable flags.
        let config_json = serde_json::json!({
            "index_path": "target/scratch/idx",
            "deterministic_seeds": true,
            "report_all": true,
            "no_exact_upfront": true,
            "no_1mm_upfront": true,
        });
        let (bt2, _cstrings) = build_config(&config_json).unwrap();
        assert_eq!(bt2.deterministic_seeds, 1);
        assert_eq!(bt2.report_all, 1);
    }

    #[test]
    fn test_config_deterministic_seeds_requires_coupling() {
        // deterministic_seeds alone (no report_all / upfront flags) is rejected
        // with a knob-named message before the C library sees it.
        let config_json = serde_json::json!({
            "index_path": "target/scratch/idx",
            "deterministic_seeds": true,
        });
        let err = build_config(&config_json).err().unwrap();
        assert!(
            err.contains("deterministic_seeds")
                && err.contains("report_all")
                && err.contains("no_exact_upfront")
                && err.contains("no_1mm_upfront"),
            "expected coupling error naming the required knobs, got: {err}"
        );
    }

    #[test]
    fn test_config_deterministic_seeds_rejects_k() {
        // Couplings satisfied but k is set — incompatible with -d.
        let config_json = serde_json::json!({
            "index_path": "target/scratch/idx",
            "deterministic_seeds": true,
            "report_all": true,
            "no_exact_upfront": true,
            "no_1mm_upfront": true,
            "k": 5,
        });
        let err = build_config(&config_json).err().unwrap();
        assert!(
            err.contains("deterministic_seeds") && err.contains("k"),
            "expected k-incompatibility error, got: {err}"
        );
    }

    #[test]
    fn test_config_mismatch_penalty_min_exceeds_max_rejected() {
        // MIN explicitly above MAX is rejected regardless of which side is set.
        let config_json = serde_json::json!({
            "index_path": "target/scratch/idx",
            "mismatch_penalty": 3,
            "mismatch_penalty_min": 5,
        });
        assert!(build_config(&config_json).is_err());
    }

    #[test]
    fn test_config_mismatch_penalty_max_alone_at_or_above_min_accepted() {
        // MAX == default MIN (2) is the floor for a lone `mismatch_penalty`.
        let config_json =
            serde_json::json!({"index_path": "target/scratch/idx", "mismatch_penalty": 2});
        let (bt2, _cstrings) = build_config(&config_json).unwrap();
        assert_eq!(bt2.mismatch_penalty, 2);
        // MIN left unset stays at the -1 sentinel (C side defaults it to 2).
        assert_eq!(bt2.mismatch_penalty_min, -1);
    }

    #[test]
    fn test_config_mismatch_penalty_min_alone_accepted() {
        // MIN alone (below default MAX 6) is valid: eff MAX 6 >= MIN 5.
        let config_json =
            serde_json::json!({"index_path": "target/scratch/idx", "mismatch_penalty_min": 5});
        let (bt2, _cstrings) = build_config(&config_json).unwrap();
        assert_eq!(bt2.mismatch_penalty_min, 5);
        assert_eq!(bt2.mismatch_penalty, -1);
    }

    // ---------------------------------------------------------------
    // Test fixture
    // ---------------------------------------------------------------

    #[test]
    fn test_build_test_index_creates_bt2_files() {
        let (_dir, prefix) = build_test_index();
        for suffix in &[
            ".1.bt2",
            ".2.bt2",
            ".3.bt2",
            ".4.bt2",
            ".rev.1.bt2",
            ".rev.2.bt2",
        ] {
            let path = format!("{prefix}{suffix}");
            assert!(
                std::path::Path::new(&path).exists(),
                "Missing index file: {path}"
            );
        }
    }

    // ---------------------------------------------------------------
    // Error paths
    // ---------------------------------------------------------------

    #[test]
    fn test_bowtie2_align_missing_index_path() {
        let batch = make_single_end_input(&["r1"], &["ACGT"], &[Some("IIII")]);

        let tool = Bowtie2AlignTool;
        let err = tool
            .execute(&serde_json::json!({}), vec![batch])
            .unwrap_err();
        assert!(
            err.contains("index_path"),
            "Expected error about index_path, got: {err}"
        );
    }

    #[test]
    fn test_bowtie2_align_invalid_index_path() {
        let batch = make_single_end_input(&["r1"], &["ACGT"], &[Some("IIII")]);

        let tool = Bowtie2AlignTool;
        let config = serde_json::json!({"index_path": "/nonexistent/path/idx"});
        assert!(tool.execute(&config, vec![batch]).is_err());
    }

    #[test]
    fn test_bowtie2_align_empty_input() {
        let (_dir, index_prefix) = build_test_index();
        let batch = make_single_end_input(&[], &[], &[]);

        let tool = Bowtie2AlignTool;
        let config = serde_json::json!({"index_path": index_prefix});
        let err = tool.execute(&config, vec![batch]).unwrap_err();
        assert!(err.contains("At least 1"), "{err}");
    }

    // ---------------------------------------------------------------
    // qual1/qual2 uniformity + paired-mate agreement (Ask 2)
    // ---------------------------------------------------------------

    /// Expect a read_input call to return Err containing `needle` and return
    /// the full error string for fixture diagnostics. Bt2InputData has no
    /// Debug impl so we can't use `Result::expect_err` directly.
    fn expect_read_input_err(batch: &RecordBatch, needle: &str) -> String {
        match Bowtie2AlignTool::read_input(std::slice::from_ref(batch)) {
            Ok(_) => panic!("expected error containing {needle:?}, got Ok"),
            Err(e) => {
                assert!(e.contains(needle), "expected {needle:?}, got: {e}");
                e
            }
        }
    }

    #[test]
    fn test_read_input_rejects_qual1_mixed_null() {
        // qual1 column has one null and one non-null row → mixed-mode rejection.
        let batch = make_single_end_input(
            &["r1", "r2"],
            &["ACGTACGTACGT", "TGCATGCATGCA"],
            &[Some("IIIIIIIIIIII"), None],
        );
        expect_read_input_err(&batch, "qual1 has mix");
    }

    #[test]
    fn test_read_input_rejects_qual2_mixed_null() {
        // qual2 column has one null and one non-null row in paired-end input.
        let qual = "IIIIIIIIIIII";
        let batch = make_paired_end_input(
            &["r1", "r2"],
            &["ACGTACGTACGT", "TGCATGCATGCA"],
            &["AAAATTTTCCCC", "GGGGTTTTAAAA"],
            &[Some(qual), Some(qual)],
            &[Some(qual), None],
        );
        expect_read_input_err(&batch, "qual2 has mix");
    }

    #[test]
    fn test_read_input_rejects_paired_qual1_set_qual2_null() {
        // Paired-end FASTQ on mate1 but FASTA on mate2 — must reject.
        let qual = "IIIIIIIIIIII";
        let batch = make_paired_end_input(
            &["r1", "r2"],
            &["ACGTACGTACGT", "TGCATGCATGCA"],
            &["AAAATTTTCCCC", "GGGGTTTTAAAA"],
            &[Some(qual), Some(qual)],
            &[None, None],
        );
        expect_read_input_err(&batch, "qual1 and qual2 must be uniformly");
    }

    #[test]
    fn test_read_input_rejects_paired_qual1_null_qual2_set() {
        // Paired-end FASTA on mate1 but FASTQ on mate2 — must reject.
        let qual = "IIIIIIIIIIII";
        let batch = make_paired_end_input(
            &["r1", "r2"],
            &["ACGTACGTACGT", "TGCATGCATGCA"],
            &["AAAATTTTCCCC", "GGGGTTTTAAAA"],
            &[None, None],
            &[Some(qual), Some(qual)],
        );
        expect_read_input_err(&batch, "qual1 and qual2 must be uniformly");
    }

    /// A null read_id or sequence1 is refused, naming its input row
    /// (counted across batches), rather than read as an empty string.
    #[test]
    fn test_read_input_refuses_a_null_read_id_or_sequence1() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("read_id", DataType::Utf8, true),
            Field::new("sequence1", DataType::Utf8, true),
        ]));
        let batch = |ids: Vec<Option<&str>>, seqs: Vec<Option<&str>>| {
            let columns: Vec<arrow::array::ArrayRef> = vec![
                Arc::new(StringArray::from(ids)),
                Arc::new(StringArray::from(seqs)),
            ];
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        };
        let first = batch(vec![Some("r1")], vec![Some("ACGT")]);
        for (second, wanted) in [
            (
                batch(vec![Some("r2"), None], vec![Some("ACGT"), Some("ACGT")]),
                "input row 3: null read_id",
            ),
            (
                batch(vec![Some("r2")], vec![None]),
                "input row 2: null sequence1",
            ),
        ] {
            match Bowtie2AlignTool::read_input(&[first.clone(), second]) {
                Ok(_) => panic!("expected {wanted:?}, got Ok"),
                Err(e) => assert!(e.contains(wanted), "expected {wanted:?}, got: {e}"),
            }
        }
    }

    #[test]
    fn test_read_input_accepts_paired_fasta() {
        // Both quals all-null on a paired-end batch must be accepted.
        let batch = make_paired_end_input(
            &["r1", "r2"],
            &["ACGTACGTACGT", "TGCATGCATGCA"],
            &["AAAATTTTCCCC", "GGGGTTTTAAAA"],
            &[None, None],
            &[None, None],
        );
        let data = Bowtie2AlignTool::read_input(&[batch]);
        let data = data.unwrap_or_else(|e| panic!("paired FASTA must parse: {e}"));
        assert_eq!(data.read_ids.len(), 2);
        assert!(data.seqs2.is_some());
        // quals1 / quals2 are still populated (per-row Option), but all None.
        assert!(data.quals1.iter().all(|q| q.is_none()));
    }

    #[test]
    fn test_read_input_rejects_mixed_paired_single_across_batches() {
        // Two record batches with the paired schema, the second with an
        // all-null sequence2 (single-end within the paired schema). Read
        // as they come, seqs2 would cover fewer reads than read_ids, and
        // the C library, given `n_reads2 = read_ids.len()`, would read past
        // the end of the pointer array.
        let qual = "IIIIIIIIIIII";
        let paired = make_paired_end_input(
            &["pair1"],
            &["ACGTACGTACGT"],
            &["AAAATTTTCCCC"],
            &[Some(qual)],
            &[Some(qual)],
        );
        // Same schema, but mate2 columns all-null = "single-end" sub-batch.
        let pseudo_single = make_paired_end_input(
            &["solo1"],
            &["TGCATGCATGCA"],
            &[""], // placeholder; we'll force null below
            &[Some(qual)],
            &[None],
        );
        // Replace sequence2 with a fully-null StringArray to model
        // "no paired data in this batch".
        let pseudo_single = {
            use arrow::array::StringArray;
            let columns: Vec<_> = pseudo_single
                .columns()
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    if pseudo_single.schema().field(i).name() == "sequence2" {
                        std::sync::Arc::new(StringArray::from(vec![Option::<&str>::None]))
                            as std::sync::Arc<dyn Array>
                    } else {
                        c.clone()
                    }
                })
                .collect();
            RecordBatch::try_new(pseudo_single.schema(), columns).unwrap()
        };

        let res = Bowtie2AlignTool::read_input(&[paired, pseudo_single]);

        match res {
            Ok(_) => panic!("expected inconsistent-paired-end rejection"),
            Err(err) => assert!(err.contains("inconsistent paired-end mode"), "got: {err}"),
        }
    }

    /// qual2 covers every paired read when one paired batch has a qual2
    /// column and another has none, in either order: the batches without
    /// it count as null qualities, so FASTQ in one and none in the other is
    /// a mix, refused before the C library reads past the qual2 array.
    #[test]
    fn test_read_input_qual2_covers_every_paired_read_across_batches() {
        let qual = "IIIIIIIIIIII";
        let with_qual2 = make_paired_end_input(
            &["pair1"],
            &["ACGTACGTACGT"],
            &["AAAATTTTCCCC"],
            &[Some(qual)],
            &[Some(qual)],
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("read_id", DataType::Utf8, false),
            Field::new("sequence1", DataType::Utf8, false),
            Field::new("sequence2", DataType::Utf8, true),
            Field::new("qual1", DataType::Utf8, true),
        ]));
        let without_qual2 = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["pair2"])),
                Arc::new(StringArray::from(vec!["TGCATGCATGCA"])),
                Arc::new(StringArray::from(vec!["GGGGTTTTAAAA"])),
                Arc::new(StringArray::from(vec![qual])),
            ],
        )
        .unwrap();
        for batches in [
            [with_qual2.clone(), without_qual2.clone()],
            [without_qual2, with_qual2],
        ] {
            match Bowtie2AlignTool::read_input(&batches) {
                Ok(data) => panic!(
                    "expected a qual2 mix, got {} qual2 values for {} paired reads",
                    data.quals2.map_or(0, |q| q.len()),
                    data.seqs2.map_or(0, |s| s.len())
                ),
                Err(e) => assert!(e.contains("qual2 has mix"), "got: {e}"),
            }
        }
    }

    #[test]
    fn test_bowtie2_align_no_unal_zero_records() {
        let (_dir, index_prefix) = build_test_index();

        // A read that won't align to the reference
        let garbage_read = "NNNNNNNNNNNNNNNNNNNNNNNNNNN";
        let garbage_qual = &"!".repeat(27);

        let batch = make_single_end_input(&["garbage"], &[garbage_read], &[Some(garbage_qual)]);

        let tool = Bowtie2AlignTool;
        let config = serde_json::json!({
            "index_path": index_prefix,
            "no_unal": true,
            "seed": 42,
        });
        let output = tool
            .execute(&config, vec![batch])
            .expect("alignment failed");
        let (_, out) = alignments_of(output);

        // Verify the zero-records path works (soa_to_record_batch handles
        // n_records==0 without UB from null pointer dereference).
        assert_eq!(out.num_columns(), 21);
    }

    // ---------------------------------------------------------------
    // Single-end FASTQ roundtrip
    // ---------------------------------------------------------------

    #[test]
    fn test_bowtie2_align_single_end_fastq_roundtrip() {
        let (_dir, index_prefix) = build_test_index();

        let read_seq = &TEST_REF[10..37]; // 27bp substring
        let read_qual = &"I".repeat(27);

        let batch = make_single_end_input(&["read1"], &[read_seq], &[Some(read_qual)]);

        let tool = Bowtie2AlignTool;
        let config = serde_json::json!({
            "index_path": index_prefix,
            "nthreads": 1,
            "seed": 42,
        });
        let output = tool
            .execute(&config, vec![batch])
            .expect("alignment failed");
        assert_outputs_described(&tool.describe(), &output);
        let (result, out) = alignments_of(output);

        assert_eq!(result["n_reads"], 1);
        assert_eq!(result["n_aligned"], 1);
        assert_eq!(result["n_unaligned"], 0);

        assert_eq!(out.num_columns(), 21);
        assert!(out.num_rows() >= 1);

        let read_id_col = out
            .column_by_name("read_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(read_id_col.value(0), "read1");

        let flags_col = out
            .column_by_name("flags")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt16Array>()
            .unwrap();
        assert!(
            flags_col.value(0) & 0x4 == 0,
            "Expected mapped (not unmapped)"
        );

        let ref_col = out
            .column_by_name("reference")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ref_col.value(0), "ref1");

        let pos_col = out
            .column_by_name("position")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert!(pos_col.value(0) > 0, "Expected positive position");

        let cigar_col = out
            .column_by_name("cigar")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(!cigar_col.value(0).is_empty(), "Expected non-empty CIGAR");

        // stop_position is the 1-based inclusive end on the reference. For
        // this perfect 27bp match alignment, that's position + 27 - 1.
        let stop_col = out
            .column_by_name("stop_position")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(
            stop_col.value(0),
            pos_col.value(0) + cigar_reference_length(cigar_col.value(0)) - 1,
            "stop_position must equal position + ref-len(CIGAR) - 1"
        );

        // Aligned records: the new int32 tags are emitted (not NULL), even
        // when the value is 0 (no mismatches / no gaps). Single-end: tag_ys
        // must be NULL (no mate).
        for n in ["tag_xn", "tag_xm", "tag_xo", "tag_xg"] {
            let c = out
                .column_by_name(n)
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert!(
                c.is_valid(0),
                "{n} must be set (not NULL) on an aligned record"
            );
        }
        let ys_col = out
            .column_by_name("tag_ys")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert!(
            ys_col.is_null(0),
            "tag_ys must be NULL on single-end alignments"
        );

        // tag_sa: always NULL — bowtie2 never emits SA. Schema-parity stub.
        let sa_col = out
            .column_by_name("tag_sa")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(sa_col.is_null(0), "tag_sa must always be NULL");

        // seq and qual are NOT in the output
        assert!(out.column_by_name("seq").is_none());
        assert!(out.column_by_name("qual").is_none());
    }

    // ---------------------------------------------------------------
    // Single-end FASTA roundtrip (no quality scores)
    // ---------------------------------------------------------------

    #[test]
    fn test_bowtie2_align_single_end_fasta_roundtrip() {
        let (_dir, index_prefix) = build_test_index();

        let read_seq = &TEST_REF[10..37];

        let batch = make_single_end_input(&["read1"], &[read_seq], &[None]);

        let tool = Bowtie2AlignTool;
        let config = serde_json::json!({
            "index_path": index_prefix,
            "nthreads": 1,
            "ignore_quals": true,
        });
        let output = tool
            .execute(&config, vec![batch])
            .expect("alignment failed");
        let (_, out) = alignments_of(output);

        assert!(out.num_rows() >= 1);
    }

    // ---------------------------------------------------------------
    // Paired-end roundtrip
    // ---------------------------------------------------------------

    #[test]
    fn test_bowtie2_align_paired_end_roundtrip() {
        let (_dir, index_prefix) = build_test_index();

        // Forward read from start, reverse read from further in the reference
        let read1 = &TEST_REF[0..30];
        let read2 = &TEST_REF[100..130];
        let qual = &"I".repeat(30);

        let batch = make_paired_end_input(
            &["pair1"],
            &[read1],
            &[read2],
            &[Some(qual.as_str())],
            &[Some(qual.as_str())],
        );

        let tool = Bowtie2AlignTool;
        let config = serde_json::json!({
            "index_path": index_prefix,
            "nthreads": 1,
            "seed": 42,
        });
        let output = tool
            .execute(&config, vec![batch])
            .expect("alignment failed");
        let (result, out) = alignments_of(output);

        // bowtie2 counts n_reads as the number of read pairs for paired-end
        assert!(result["n_reads"].as_i64().unwrap() >= 1);
        let n_concordant = result["n_aligned_concordant"].as_i64().unwrap();

        // Paired-end produces 2 records (one per mate)
        assert!(out.num_rows() >= 1);

        let flags_col = out
            .column_by_name("flags")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt16Array>()
            .unwrap();
        let has_paired_flag = (0..out.num_rows()).any(|i| flags_col.value(i) & 0x1 != 0);
        assert!(
            has_paired_flag,
            "Expected paired flag in at least one record"
        );

        // YS:i (opposite mate's score) is set on a record iff this record
        // was emitted as part of a paired alignment where the mate also has
        // a valid score (bowtie2's `summ.paired() && rs->oscore().valid()`
        // condition; see ext/bowtie2/aln_sink_columnar.cpp). The TEST_REF
        // fixture is intentionally repetitive, so concordant alignment is
        // not guaranteed across bowtie2 versions — only check YS when the
        // run actually produced a concordant pair.
        if n_concordant >= 1 {
            let ys_col = out
                .column_by_name("tag_ys")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let aligned_paired = (0..out.num_rows()).any(|i| {
                (flags_col.value(i) & 0x4) == 0
                    && (flags_col.value(i) & 0x1) != 0
                    && ys_col.is_valid(i)
            });
            assert!(
                aligned_paired,
                "n_aligned_concordant >= 1 but no record carries a tag_ys value"
            );
        }
    }

    // ---------------------------------------------------------------
    // Paired-end YS positive case (non-repetitive synthetic ref so the
    // pair aligns concordantly; bowtie2 then sets YS:i to the opposite
    // mate's AS:i score and the columnar path must carry it through).
    // ---------------------------------------------------------------

    #[test]
    fn test_bowtie2_align_paired_end_tag_ys_set() {
        // 240bp non-repetitive synthetic reference. Picked to be unique
        // enough at 30bp granularity that bowtie2 reports a single
        // concordant pair under default parameters.
        const UNIQUE_REF: &str = "GATTACAGTACCAGCTAGGTCAGCGAATCGTACGCAGTACCATTG\
ACGTACGGTACGAATCAGCTGAGCTAGCATCGATCGTAGCATGAC\
ATGCATGCAATGCATTGCATGCAGGTACGATCAGACGTACGCAGT\
ACCAGTACAGCTAGCATCGATCAGCTAGCGATTGCATCAGCATGC\
AGCAGCTAGCATCGATCAGCTAGCGATTGAGCATGCATGAGGCAT\
CGATCATGCATGCAGGTACGATCAGACAGGCTAGCATCGATCAGC";

        let (_dir, index_prefix) = build_test_index_with_ref(UNIQUE_REF);

        fn reverse_complement(s: &str) -> String {
            s.chars()
                .rev()
                .map(|c| match c {
                    'A' => 'T',
                    'T' => 'A',
                    'C' => 'G',
                    'G' => 'C',
                    'N' => 'N',
                    other => other,
                })
                .collect()
        }

        // FR orientation: mate1 forward, mate2 reverse-complement of a
        // downstream region. With ~90bp between them, this is a textbook
        // concordant pair under bowtie2's default insert range.
        let read1 = UNIQUE_REF[10..40].to_string();
        let read2 = reverse_complement(&UNIQUE_REF[100..130]);
        let qual = "I".repeat(30);

        let batch = make_paired_end_input(
            &["pair1"],
            &[read1.as_str()],
            &[read2.as_str()],
            &[Some(qual.as_str())],
            &[Some(qual.as_str())],
        );

        let tool = Bowtie2AlignTool;
        let config = serde_json::json!({
            "index_path": index_prefix,
            "nthreads": 1,
            "seed": 42,
        });
        let output = tool
            .execute(&config, vec![batch])
            .expect("alignment failed");
        let (result, out) = alignments_of(output);

        assert!(
            result["n_aligned_concordant"].as_i64().unwrap() >= 1,
            "non-repetitive PE fixture must produce a concordant pair, got result={result}"
        );

        let flags_col = out
            .column_by_name("flags")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt16Array>()
            .unwrap();
        let ys_col = out
            .column_by_name("tag_ys")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let as_col = out
            .column_by_name("tag_as")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();

        // Cross-mate parity: for a properly-paired alignment, YS on mate A
        // equals AS on mate B. Same invariant bowtie2's test_align_tag_fields.c
        // verifies on the lambda fixture — just doing it once here so the
        // pointer plumbing is end-to-end checked from Rust.
        let mut checked_pairs = 0;
        for i in 0..out.num_rows() {
            if (flags_col.value(i) & 0x4) != 0 {
                continue; // unmapped
            }
            if (flags_col.value(i) & 0x2) == 0 {
                continue; // not properly paired
            }
            assert!(
                ys_col.is_valid(i),
                "tag_ys must be set on a properly-paired mapped record (row {i})"
            );
            // Find the sibling mate (same read_id, different mate bit).
            let sibling = (0..out.num_rows()).find(|&j| {
                j != i && (flags_col.value(j) & 0x4) == 0 && (flags_col.value(j) & 0x2) != 0
            });
            if let Some(j) = sibling {
                assert!(as_col.is_valid(j), "sibling AS must be set when YS was set");
                assert_eq!(
                    ys_col.value(i),
                    as_col.value(j),
                    "YS on row {i} must equal AS on sibling row {j}"
                );
                checked_pairs += 1;
            }
        }
        assert!(
            checked_pairs >= 1,
            "Expected to check at least one mate pair for YS==AS_sibling"
        );
    }

    // ---------------------------------------------------------------
    // Unaligned record: tag_xn/xm/xo/xg/ys must be NULL, stop_position == 0
    // ---------------------------------------------------------------

    #[test]
    fn test_bowtie2_align_unaligned_nulls() {
        let (_dir, index_prefix) = build_test_index();

        // A garbage read that won't align. Without no_unal, bowtie2 emits
        // one unmapped SAM record per read; that's what we want to inspect.
        let garbage_read = "TTTTTTTTTTTTTTTTTTTTTTTTTTT";
        let garbage_qual = &"!".repeat(27);

        let batch = make_single_end_input(&["garbage"], &[garbage_read], &[Some(garbage_qual)]);

        let tool = Bowtie2AlignTool;
        let config = serde_json::json!({
            "index_path": index_prefix,
            "seed": 42,
        });
        let output = tool
            .execute(&config, vec![batch])
            .expect("alignment failed");
        let (_, out) = alignments_of(output);

        assert_eq!(out.num_rows(), 1, "Expected 1 unmapped record");

        let flags_col = out
            .column_by_name("flags")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt16Array>()
            .unwrap();
        assert!(
            (flags_col.value(0) & 0x4) != 0,
            "Unaligned record must have SAM unmapped flag set"
        );

        // stop_position must be 0 (no reference span)
        let stop_col = out
            .column_by_name("stop_position")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(stop_col.value(0), 0, "stop_position must be 0 on unmapped");

        // All five new int32 tags must be NULL on the unmapped row.
        for n in ["tag_ys", "tag_xn", "tag_xm", "tag_xo", "tag_xg"] {
            let c = out
                .column_by_name(n)
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert!(
                c.is_null(0),
                "{n} must be NULL on an unmapped record (was: {:?})",
                c.value(0)
            );
        }
    }

    // ---------------------------------------------------------------
    // describe() completeness
    // ---------------------------------------------------------------

    #[test]
    fn test_describe_completeness() {
        let tool = Bowtie2AlignTool;
        let desc = tool.describe();
        assert_eq!(desc.name, "bowtie2-align");
        assert_eq!(desc.schema_version, 2);

        assert_eq!(desc.input_schema.len(), 5);
        assert_eq!(desc.outputs[0].schema.len(), 21);

        // Spot-check the v0.3-derived columns are advertised.
        let output_names: Vec<&str> = desc.outputs[0].schema.iter().map(|f| f.name).collect();
        for n in [
            "stop_position",
            "tag_ys",
            "tag_xn",
            "tag_xm",
            "tag_xo",
            "tag_xg",
            "tag_sa",
        ] {
            assert!(output_names.contains(&n), "describe() missing {n}");
        }

        let param_names: Vec<&str> = desc.config_params.iter().map(|p| p.name).collect();
        assert!(param_names.contains(&"index_path"));
        assert!(param_names.contains(&"nthreads"));
        assert!(param_names.contains(&"preset"));
        assert!(param_names.contains(&"seed"));
        assert!(param_names.contains(&"k"));
        assert!(param_names.contains(&"trim5"));
        assert!(param_names.contains(&"match_bonus"));
        assert!(param_names.contains(&"mismatch_penalty"));
        assert!(param_names.contains(&"mismatch_penalty_min"));
        assert!(param_names.contains(&"min_insert"));
        assert!(param_names.contains(&"mate_orientation"));
        assert!(param_names.contains(&"seed_mismatches"));
        assert!(param_names.contains(&"lowseeds"));
        assert!(param_names.contains(&"no_exact_upfront"));
        assert!(param_names.contains(&"no_1mm_upfront"));
        assert!(param_names.contains(&"deterministic_seeds"));
        // --mm is a caller-controllable knob (advertised as `memory_mapped`).
        assert!(param_names.contains(&"memory_mapped"));
        assert!(!param_names.contains(&"mm"));
        assert!(param_names.contains(&"no_unal"));
        assert!(param_names.contains(&"xeq"));
        assert!(param_names.contains(&"ignore_quals"));
        assert!(param_names.contains(&"reorder"));
        assert!(param_names.contains(&"verbose"));

        let meta_names: Vec<&str> = desc.response_metadata.iter().map(|m| m.name).collect();
        assert!(meta_names.contains(&"n_reads"));
        assert!(meta_names.contains(&"n_aligned"));
        assert!(meta_names.contains(&"elapsed_ms"));
    }

    // -- Streaming context tests --

    #[test]
    fn test_bowtie2_create_streaming_context() {
        let (_dir, prefix) = build_test_index();
        let tool = Bowtie2AlignTool;
        let config = serde_json::json!({"index_path": prefix});
        let result = tool.create_streaming_context(&config);
        assert!(
            result.is_ok(),
            "create_streaming_context failed: {:?}",
            result.err()
        );
        assert!(result.unwrap().is_some());
    }

    #[test]
    fn test_bowtie2_streaming_bad_index_path() {
        let tool = Bowtie2AlignTool;
        let config = serde_json::json!({"index_path": "/nonexistent/path"});
        match tool.create_streaming_context(&config) {
            Err(e) => assert!(
                e.contains("Failed") || e.contains("context"),
                "Unexpected error: {e}"
            ),
            Ok(_) => panic!("Expected error for bad index path"),
        }
    }

    #[test]
    fn test_bowtie2_streaming_run_batch() {
        let (_dir, prefix) = build_test_index();
        let tool = Bowtie2AlignTool;
        let config = serde_json::json!({"index_path": prefix});
        let mut ctx = tool
            .create_streaming_context(&config)
            .expect("context creation failed")
            .expect("tool should support streaming");

        // Single-end read from TEST_REF[10..37]
        let read_seq = &TEST_REF[10..37];
        let batch = make_single_end_input(
            &["read1"],
            &[read_seq],
            &[Some(&"I".repeat(read_seq.len()))],
        );

        let output = ctx.run_batch(vec![batch]).expect("run_batch failed");
        let (result, out) = alignments_of(output);
        assert_eq!(result["n_reads"], 1);
        assert_eq!(result["n_aligned"], 1);
        assert!(out.num_rows() > 0);
    }

    #[test]
    fn test_bowtie2_streaming_two_batches() {
        let (_dir, prefix) = build_test_index();
        let tool = Bowtie2AlignTool;
        let config = serde_json::json!({"index_path": prefix});
        let mut ctx = tool
            .create_streaming_context(&config)
            .expect("context creation failed")
            .expect("tool should support streaming");

        // Batch 1: read from positions 10-37
        let read1 = &TEST_REF[10..37];
        let batch1 =
            make_single_end_input(&["read_a"], &[read1], &[Some(&"I".repeat(read1.len()))]);
        let output = ctx.run_batch(vec![batch1]).expect("Batch 1 failed");
        assert_eq!(output.result["n_aligned"], 1);

        // Batch 2: read from positions 50-77
        let read2 = &TEST_REF[50..77];
        let batch2 =
            make_single_end_input(&["read_b"], &[read2], &[Some(&"I".repeat(read2.len()))]);
        let output = ctx.run_batch(vec![batch2]).expect("Batch 2 failed");
        assert_eq!(output.result["n_aligned"], 1);
    }

    /// The rows of `testdata/bowtie2-align-simulated.tsv`: native Linux's,
    /// at one thread (`align_simulated_reads(1)`). After a bowtie2 bump that
    /// changes them, run the test on x86-64 Linux and take the file it
    /// writes (`assert_rows`) once the differences are understood.
    const SIMULATED_ROWS: &str = include_str!("testdata/bowtie2-align-simulated.tsv");

    /// The rows the simulated reads (`simulated_reads`) give against the
    /// index of the simulated reference, at `nthreads` and otherwise the
    /// defaults, through one context: the single-end batch, then the paired.
    fn align_simulated_reads(nthreads: i64) -> String {
        let reference = simulated_reference();
        let dir = scratch_dir();
        let index = build_index(&reference, dir.path());
        let reads = simulated_reads(&reference);
        let config = serde_json::json!({"index_path": index, "nthreads": nthreads});
        let mut ctx = Bowtie2AlignTool
            .create_streaming_context(&config)
            .expect("context creation failed")
            .expect("tool should support streaming");

        let ids: Vec<&str> = reads.single.iter().map(|(id, _)| id.as_str()).collect();
        let seqs: Vec<&str> = reads.single.iter().map(|(_, r)| r.seq.as_str()).collect();
        let quals: Vec<Option<&str>> = (reads.single.iter())
            .map(|(_, r)| Some(r.qual.as_str()))
            .collect();
        let single = make_single_end_input(&ids, &seqs, &quals);
        let (_, single) = alignments_of(ctx.run_batch(vec![single]).expect("single-end"));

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
        let (_, paired) = alignments_of(ctx.run_batch(vec![paired]).expect("paired"));

        rows_tsv(&[single, paired])
    }

    /// Rows as `rows_tsv` writes them, the header first and the rows sorted.
    fn sorted_rows(tsv: &str) -> String {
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
    fn assert_rows(actual: &str, expected: &str, name: &str) {
        if actual == expected {
            return;
        }
        let path = format!("{}/target/test-scratch/{name}", env!("CARGO_MANIFEST_DIR"));
        std::fs::write(&path, actual).unwrap();
        let (line, (got, want)) = (actual.lines().zip(expected.lines()).enumerate())
            .find(|(_, (got, want))| got != want)
            .unwrap_or((0, ("(a line count differs)", "")));
        panic!(
            "line {}: got\n{got}\nexpected\n{want}\nall rows: {path}",
            line + 1
        );
    }

    /// The simulated reads at the defaults (one thread) give native Linux's
    /// rows on every target.
    #[test]
    fn test_simulated_reads_align_as_natively() {
        let rows = align_simulated_reads(1);
        assert_rows(&rows, SIMULATED_ROWS, "bowtie2-align-simulated.tsv");
    }

    /// At two threads the simulated reads give the rows one thread gives,
    /// in the order the threads finish them, on every target with threads.
    #[cfg(any(not(target_os = "emscripten"), target_feature = "atomics"))]
    #[test]
    fn test_simulated_reads_align_as_natively_on_two_threads() {
        assert_rows(
            &sorted_rows(&align_simulated_reads(2)),
            &sorted_rows(SIMULATED_ROWS),
            "bowtie2-align-simulated-2-threads.tsv",
        );
    }

    /// A refused batch (a quality string shorter or longer than its read) is
    /// answered with an error, and the context aligns the next batch.
    #[test]
    fn test_bowtie2_refused_batch_leaves_the_context_usable() {
        let (_dir, prefix) = build_test_index();
        let config = serde_json::json!({"index_path": prefix});
        let mut ctx = Bowtie2AlignTool
            .create_streaming_context(&config)
            .expect("context creation failed")
            .expect("tool should support streaming");

        let read = &TEST_REF[10..37];
        let long_qual = "I".repeat(read.len() + 5);
        for qual in ["IIII", long_qual.as_str()] {
            let refused = make_single_end_input(&["refused"], &[read], &[Some(qual)]);
            let Err(err) = ctx.run_batch(vec![refused]) else {
                panic!(
                    "quality of {} accepted for a read of {}",
                    qual.len(),
                    read.len()
                );
            };
            let wanted = format!(
                "input row 1: qual1 has {} qualities for a read of {} bases",
                qual.len(),
                read.len()
            );
            assert!(err.contains(&wanted), "{err}");
        }

        let batch = make_single_end_input(&["read"], &[read], &[Some(&"I".repeat(read.len()))]);
        let output = ctx
            .run_batch(vec![batch])
            .expect("the batch after the refused one");
        assert_eq!(output.result["n_aligned"], 1);
    }

    /// A read bowtie2's in-memory parser would drop or refuse is refused
    /// before bowtie2 sees it (and before the index is loaded), naming its
    /// input row and column. A letter of any case and `.` pass.
    #[test]
    fn test_reads_bowtie2_would_drop_or_refuse_are_refused() {
        let config = serde_json::json!({"index_path": "/nonexistent/index"});
        let good = "ACGTACGTAC";
        let good_qual = "IIIIIIIIII";
        let run = |batch: RecordBatch| Bowtie2AlignTool.execute(&config, vec![batch]);
        // Row 2 of a single-end input: its sequence, and its quality (row 1
        // gets a good quality when row 2 has one)
        let single = |seq: &str, qual: Option<&str>| {
            make_single_end_input(
                &["ok", "bad"],
                &[good, seq],
                &[qual.map(|_| good_qual), qual],
            )
        };
        let cases = [
            (
                single("ACG-TACGTA", None),
                "input row 2: sequence1 holds '-' at position 4",
            ),
            (
                single("ACGT*CGTAC", None),
                "input row 2: sequence1 holds '*' at position 5",
            ),
            (
                single("ACGT1CGTAC", None),
                "input row 2: sequence1 holds '1' at position 5",
            ),
            (
                single("ACGT CGTAC", None),
                "input row 2: sequence1 holds ' ' at position 5",
            ),
            (
                single("ACGTéCGTA", None),
                "input row 2: sequence1 holds 'é' at position 5",
            ),
            (single("", None), "input row 2: sequence1 is empty"),
            (
                single("ACGT\0CGTAC", None),
                "input row 2: sequence1 holds a NUL byte",
            ),
            (
                single(good, Some("IIII")),
                "input row 2: qual1 has 4 qualities for a read of 10 bases",
            ),
            (
                single(good, Some("IIIIIIIIIIII")),
                "input row 2: qual1 has 12 qualities for a read of 10 bases",
            ),
            (
                single(good, Some("IIII IIIII")),
                "input row 2: qual1 holds ' ' at position 5",
            ),
            (
                single(good, Some("IIII\u{1f}IIIII")),
                "input row 2: qual1 holds '\\u{1f}' at position 5",
            ),
            (
                single(good, Some("IIIIéIIII")),
                "input row 2: qual1 holds 'é' at position 5",
            ),
            (
                single(good, Some("IIII\0IIIII")),
                "input row 2: qual1 holds a NUL byte",
            ),
            (
                make_single_end_input(&["ok", "a\tb"], &[good, good], &[None, None]),
                "input row 2: read_id holds a tab",
            ),
            (
                make_paired_end_input(
                    &["ok", "bad"],
                    &[good, good],
                    &[good, "ACG-TACGTA"],
                    &[None, None],
                    &[None, None],
                ),
                "input row 2: sequence2 holds '-' at position 4",
            ),
            (
                make_paired_end_input(
                    &["ok", "bad"],
                    &[good, good],
                    &[good, ""],
                    &[None, None],
                    &[None, None],
                ),
                "input row 2: sequence2 is empty",
            ),
            (
                make_paired_end_input(
                    &["ok", "bad"],
                    &[good, good],
                    &[good, good],
                    &[Some(good_qual), Some(good_qual)],
                    &[Some(good_qual), Some("III")],
                ),
                "input row 2: qual2 has 3 qualities for a read of 10 bases",
            ),
        ];
        for (batch, wanted) in cases {
            let Err(err) = run(batch) else {
                panic!("accepted: {wanted}")
            };
            assert!(err.contains(wanted), "wanted {wanted:?}, got {err:?}");
        }
        // Letters of either case (bowtie2 reads a non-ACGT letter as N) and
        // `.` reach the index, which does not exist here
        for seq in ["acgtacgtac", "ACGTRYKMAC", "ACGT.CGTAC"] {
            let Err(err) = run(single(seq, None)) else {
                panic!("{seq}: aligned without an index")
            };
            assert!(!err.contains("input row"), "{seq}: {err}");
        }
    }

    /// A `.` in a read is read as `N`, as bowtie2's FASTA and FASTQ parsers
    /// read it: the read aligns as it would with `N` there.
    #[test]
    fn test_a_dot_in_a_read_aligns_as_n() {
        let (_dir, prefix) = build_test_index();
        let config = serde_json::json!({"index_path": prefix});
        let with = |range: std::ops::Range<usize>, c: &str| {
            let mut read = TEST_REF[range].to_string();
            read.replace_range(20..21, c);
            read
        };
        let rows = |batch: RecordBatch| {
            let output = Bowtie2AlignTool.execute(&config, vec![batch]).unwrap();
            let (_, alignments) = alignments_of(output);
            rows_tsv(&[alignments])
        };
        let qual = "I".repeat(50);
        for quals in [None, Some(qual.as_str())] {
            let single = |c| {
                let read = with(10..60, c);
                rows(make_single_end_input(&["r"], &[&read], &[quals]))
            };
            assert_eq!(single("."), single("N"), "single-end, quality {quals:?}");
            let paired = |c| {
                let (mate1, mate2) = (with(0..50, c), with(120..170, c));
                rows(make_paired_end_input(
                    &["r"],
                    &[&mate1],
                    &[&mate2],
                    &[quals],
                    &[quals],
                ))
            };
            assert_eq!(paired("."), paired("N"), "paired, quality {quals:?}");
        }
    }
}
