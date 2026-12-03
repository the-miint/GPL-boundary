use std::ffi::{CStr, CString};
use std::io::Write;
use std::os::raw::{c_char, c_int, c_void};

use arrow::record_batch::RecordBatch;

use crate::tools::{
    config_bool, config_cint, config_i64, config_knobs_known, config_str, holds_nul, non_null,
    thread_count, utf8_column, ConfigParam, FieldDescription, GplTool, ToolDescription, ToolOutput,
    ToolRegistration,
};

// ---------------------------------------------------------------------------
// FFI bindings — mirror ext/bowtie2/bt2_api.h (build API)
// ---------------------------------------------------------------------------

#[repr(C)]
pub struct Bt2BuildConfig {
    pub struct_size: usize,
    pub ref_paths: *const *const c_char,
    pub n_ref_paths: usize,
    pub output_base: *const c_char,
    pub nthreads: c_int,
    pub seed: i64,
    pub offrate: c_int,
    pub packed: c_int,
    pub quiet: c_int,
    pub log_fn: Option<unsafe extern "C" fn(*mut c_void, c_int, *const c_char)>,
    pub log_user_data: *mut c_void,
}

#[repr(C)]
pub struct Bt2BuildStats {
    pub elapsed_ms: i64,
}

#[allow(non_camel_case_types)]
pub type bt2_build_ctx_t = c_void;

extern "C" {
    pub fn bt2_build_config_init(config: *mut Bt2BuildConfig);
    pub fn bt2_build_create(
        config: *const Bt2BuildConfig,
        error_out: *mut c_int,
    ) -> *mut bt2_build_ctx_t;
    pub fn bt2_build_run(ctx: *mut bt2_build_ctx_t, stats_out: *mut Bt2BuildStats) -> c_int;
    pub fn bt2_build_destroy(ctx: *mut bt2_build_ctx_t);
    pub fn bt2_build_last_error(ctx: *const bt2_build_ctx_t) -> *const c_char;
}

use crate::tools::bowtie2_ffi::{bt2_strerror, BOWTIE2_VERSION, BT2_OK, HAS_THREADS};

const INDEX_SUFFIXES_SMALL: &[&str] = &[
    ".1.bt2",
    ".2.bt2",
    ".3.bt2",
    ".4.bt2",
    ".rev.1.bt2",
    ".rev.2.bt2",
];

const INDEX_SUFFIXES_LARGE: &[&str] = &[
    ".1.bt2l",
    ".2.bt2l",
    ".3.bt2l",
    ".4.bt2l",
    ".rev.1.bt2l",
    ".rev.2.bt2l",
];

unsafe extern "C" fn stderr_log_callback(
    _user_data: *mut c_void,
    _level: c_int,
    msg: *const c_char,
) {
    if !msg.is_null() {
        let s = CStr::from_ptr(msg).to_string_lossy();
        // bowtie2 routes cerr/cout through LogCallbackStreambuf, which flushes
        // one line per call with the trailing newline stripped. Re-add it with
        // eprintln! so successive log lines don't run together on one line.
        eprintln!("{s}");
    }
}

// ---------------------------------------------------------------------------
// Tool struct + registration
// ---------------------------------------------------------------------------

pub struct Bowtie2BuildTool;

inventory::submit! {
    ToolRegistration {
        create: || Box::new(Bowtie2BuildTool),
    }
}

// ---------------------------------------------------------------------------
// Input reading + FASTA materialization
// ---------------------------------------------------------------------------

struct BuildInput {
    names: Vec<String>,
    seqs: Vec<String>,
    n_bases: i64,
}

fn read_input(batches: &[RecordBatch]) -> Result<BuildInput, String> {
    let mut names = Vec::new();
    let mut seqs = Vec::new();
    let mut n_bases: i64 = 0;
    for batch in batches {
        let (name_col, seq_col) = (utf8_column(batch, "name")?, utf8_column(batch, "sequence")?);
        for i in 0..batch.num_rows() {
            let row = names.len() + 1;
            let n = non_null(name_col, i, row, "name")?;
            let s = non_null(seq_col, i, row, "sequence")?;
            // Refused before the FASTA, as the other tools refuse a NUL
            for (value, column) in [(n, "name"), (s, "sequence")] {
                if value.contains('\0') {
                    return Err(holds_nul(row, column));
                }
            }
            // FASTA convention is that bowtie2-build splits names on the
            // first whitespace character — `>chr1 dna:primary` becomes
            // reference name `chr1` in the index, silently dropping the
            // suffix. That would make the names emitted by bowtie2-align
            // differ from what miint sent in, with no error to point at.
            // Reject *any* whitespace (and '\n' / '>' which would corrupt
            // the FASTA record boundary) up front so the failure mode is
            // a clear error rather than silent name truncation.
            if n.is_empty() {
                return Err(format!("input row {row}: empty name"));
            }
            if n.chars().any(|c| c.is_whitespace()) || n.contains('>') {
                return Err(format!(
                    "input row {row}: name contains whitespace or '>'; bowtie2 \
                     would silently truncate it (FASTA name = first token). \
                     Strip these before submitting.",
                ));
            }
            if s.contains('\n') || s.contains('\r') || s.contains('>') {
                return Err(format!(
                    "input row {row}: sequence contains a newline or '>' character"
                ));
            }
            n_bases += s.len() as i64;
            names.push(n.to_string());
            seqs.push(s.to_string());
        }
    }
    Ok(BuildInput {
        names,
        seqs,
        n_bases,
    })
}

fn write_fasta(path: &std::path::Path, input: &BuildInput) -> Result<(), String> {
    let mut f =
        std::fs::File::create(path).map_err(|e| format!("Failed to create FASTA tempfile: {e}"))?;
    for (n, s) in input.names.iter().zip(input.seqs.iter()) {
        writeln!(f, ">{n}").map_err(|e| format!("Failed to write FASTA: {e}"))?;
        // Wrap at 80 columns to match conventional FASTA line length;
        // bowtie2-build doesn't care, but it keeps the tempfile readable
        // when debugging build failures.
        for chunk in s.as_bytes().chunks(80) {
            f.write_all(chunk)
                .map_err(|e| format!("Failed to write FASTA: {e}"))?;
            f.write_all(b"\n")
                .map_err(|e| format!("Failed to write FASTA: {e}"))?;
        }
    }
    f.flush()
        .map_err(|e| format!("Failed to flush FASTA: {e}"))?;
    Ok(())
}

fn collect_index_files(index_path: &str) -> Vec<String> {
    let mut files: Vec<String> = INDEX_SUFFIXES_SMALL
        .iter()
        .chain(INDEX_SUFFIXES_LARGE.iter())
        .filter_map(|sfx| {
            let p = format!("{index_path}{sfx}");
            if std::path::Path::new(&p).exists() {
                Some(p)
            } else {
                None
            }
        })
        .collect();
    files.sort();
    files
}

// ---------------------------------------------------------------------------
// GplTool implementation
// ---------------------------------------------------------------------------

impl GplTool for Bowtie2BuildTool {
    fn name(&self) -> &str {
        "bowtie2-build"
    }

    fn version(&self) -> String {
        BOWTIE2_VERSION.to_string()
    }

    fn schema_version(&self) -> u32 {
        1
    }

    fn describe(&self) -> ToolDescription {
        ToolDescription {
            name: "bowtie2-build",
            version: self.version(),
            schema_version: self.schema_version(),
            // 2: --describe's `outputs` replaces `output_schema` (none here).
            describe_version: 2,
            description: "Build a bowtie2 index from in-memory FASTA-style sequences",
            config_params: vec![
                ConfigParam {
                    name: "index_path",
                    param_type: "string",
                    default: serde_json::json!(null),
                    description: "Output index basename (required); .bt2 files written here",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "nthreads",
                    param_type: "integer",
                    default: serde_json::json!(1),
                    description: "Number of build threads (>= 1)",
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
                    name: "offrate",
                    param_type: "integer",
                    default: serde_json::json!(4),
                    description: "Suffix-array sampling rate: 1 in 2^N",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "packed",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Use packed strings (less RAM, slower build)",
                    allowed_values: vec![],
                },
                ConfigParam {
                    name: "verbose",
                    param_type: "boolean",
                    default: serde_json::json!(false),
                    description: "Write build log to stderr",
                    allowed_values: vec![],
                },
            ],
            input_schema: vec![
                FieldDescription {
                    name: "name",
                    arrow_type: "Utf8",
                    nullable: false,
                    description: "Sequence identifier",
                },
                FieldDescription {
                    name: "sequence",
                    arrow_type: "Utf8",
                    nullable: false,
                    description: "DNA sequence",
                },
            ],
            // bowtie2-build emits index files on disk, not Arrow output.
            outputs: vec![],
            response_metadata: vec![
                FieldDescription {
                    name: "elapsed_ms",
                    arrow_type: "integer",
                    nullable: false,
                    description: "Wall-clock build time",
                },
                FieldDescription {
                    name: "n_sequences",
                    arrow_type: "integer",
                    nullable: false,
                    description: "Sequences in input",
                },
                FieldDescription {
                    name: "n_bases",
                    arrow_type: "integer",
                    nullable: false,
                    description: "Total bases in input",
                },
                FieldDescription {
                    name: "index_files",
                    arrow_type: "array<string>",
                    nullable: false,
                    description: "Paths of .bt2 / .bt2l files written",
                },
            ],
        }
    }

    fn execute(
        &self,
        config: &serde_json::Value,
        batches: Vec<RecordBatch>,
    ) -> Result<ToolOutput, String> {
        config_knobs_known(config, &self.describe().config_params)?;
        let index_path = config_str(config, "index_path")?
            .ok_or("index_path is required (output basename for .bt2 files)")?
            .to_string();

        let verbose = config_bool(config, "verbose")?.unwrap_or(false);
        let nthreads = (config_cint(config, "nthreads")?)
            .map(|n| thread_count("nthreads", n, HAS_THREADS))
            .transpose()?;
        let seed = config_i64(config, "seed")?;
        let offrate = config_cint(config, "offrate")?;
        let packed = config_bool(config, "packed")?;

        let input = read_input(&batches)?;
        // Copied out: release the batches before the build
        drop(batches);

        if input.names.is_empty() {
            return Err("At least 1 sequence required".to_string());
        }
        let n_seqs = input.names.len() as i64;
        let n_bases = input.n_bases;

        // Materialize a tempfile FASTA: bowtie2's C builder API takes disk
        // paths only (`ref_paths`).
        let tmpfile = (tempfile::Builder::new()
            .prefix("gb-bt2-build-")
            .suffix(".fa"))
        .tempfile()
        .map_err(|e| format!("Failed to create FASTA tempfile: {e}"))?;
        write_fasta(tmpfile.path(), &input)?;

        let ref_path_c = CString::new(tmpfile.path().to_string_lossy().as_ref())
            .map_err(|_| "FASTA tempfile path contains a null byte")?;
        let output_base_c =
            CString::new(index_path.as_str()).map_err(|_| "index_path contains a null byte")?;
        let ref_ptrs: [*const c_char; 1] = [ref_path_c.as_ptr()];

        // SAFETY: `bt2.ref_paths`, `bt2.output_base`, and the `ref_ptrs`
        // array contain raw pointers into `ref_path_c`, `output_base_c`, and
        // `ref_ptrs` itself. All three bindings are owned by this function
        // and live through the entire `unsafe` block (no early move, no
        // shadowing), so the pointers remain valid for the duration of every
        // FFI call below. `tmpfile` is similarly held until end-of-scope so
        // the FASTA file referenced by `ref_path_c` is not unlinked
        // prematurely. If you refactor any of these out of this function,
        // bundle them so the lifetime invariant stays visible.
        let stats = unsafe {
            let mut bt2: Bt2BuildConfig = std::mem::zeroed();
            bt2_build_config_init(&mut bt2);
            bt2.ref_paths = ref_ptrs.as_ptr();
            bt2.n_ref_paths = 1;
            bt2.output_base = output_base_c.as_ptr();

            if let Some(v) = nthreads {
                bt2.nthreads = v;
            }
            if let Some(v) = seed {
                bt2.seed = v;
            }
            if let Some(v) = offrate {
                bt2.offrate = v;
            }
            if let Some(v) = packed {
                bt2.packed = if v { 1 } else { 0 };
            }

            bt2.quiet = 1;
            if verbose {
                bt2.log_fn = Some(stderr_log_callback);
            }

            let mut error_code: c_int = 0;
            let ctx = bt2_build_create(&bt2, &mut error_code);
            if ctx.is_null() {
                let cat = CStr::from_ptr(bt2_strerror(error_code))
                    .to_string_lossy()
                    .into_owned();
                return Err(format!("Failed to create bowtie2 build context: {cat}"));
            }

            let mut stats: Bt2BuildStats = std::mem::zeroed();
            let rc = bt2_build_run(ctx, &mut stats);
            if rc != BT2_OK {
                let cat = CStr::from_ptr(bt2_strerror(rc))
                    .to_string_lossy()
                    .into_owned();
                let detail = CStr::from_ptr(bt2_build_last_error(ctx))
                    .to_string_lossy()
                    .into_owned();
                bt2_build_destroy(ctx);
                return Err(format!("{cat}: {detail}"));
            }

            bt2_build_destroy(ctx);
            stats
        };

        // bt2_build_run can report success while having written zero (or
        // partial) index files — e.g. if the output directory is unwritable
        // and the C code's error reporting misses it. A complete index is
        // always 6 files of one variant; anything less is a real failure
        // that we must surface so miint doesn't try to align against a
        // non-existent index.
        let index_files = collect_index_files(&index_path);
        let small_count = INDEX_SUFFIXES_SMALL
            .iter()
            .filter(|s| index_files.iter().any(|f| f.ends_with(*s)))
            .count();
        let large_count = INDEX_SUFFIXES_LARGE
            .iter()
            .filter(|s| index_files.iter().any(|f| f.ends_with(*s)))
            .count();
        if small_count != INDEX_SUFFIXES_SMALL.len() && large_count != INDEX_SUFFIXES_LARGE.len() {
            return Err(format!(
                "bowtie2-build returned success but only {} of {} index files \
                 were found at {} (found: {:?}). The index is incomplete.",
                index_files.len(),
                INDEX_SUFFIXES_SMALL.len(),
                index_path,
                index_files,
            ));
        }

        let result = serde_json::json!({
            "elapsed_ms": stats.elapsed_ms,
            "n_sequences": n_seqs,
            "n_bases": n_bases,
            "index_files": index_files,
        });
        Ok(ToolOutput {
            outputs: vec![],
            result,
        })
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{build_index, scratch_dir, simulated_reference};
    use arrow::array::StringArray;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use sha2::Digest;
    use std::sync::Arc;

    /// Every knob is parsed strictly, before the input is read.
    #[test]
    fn test_every_knob_is_parsed_strictly() {
        let execute = |c: &serde_json::Value| Bowtie2BuildTool.execute(c, vec![]).map(|_| ());
        crate::test_util::assert_config_strict(
            &Bowtie2BuildTool.describe(),
            serde_json::json!({"index_path": "/nonexistent/index"}),
            &[&execute],
        );
    }

    #[test]
    fn test_build_config_struct_abi_size() {
        let mut config: Bt2BuildConfig = unsafe { std::mem::zeroed() };
        unsafe { bt2_build_config_init(&mut config) };
        assert_eq!(
            config.struct_size,
            std::mem::size_of::<Bt2BuildConfig>(),
            "ABI mismatch: Rust Bt2BuildConfig ({} bytes) vs C bt2_build_config_t ({} bytes). \
             Check field types and padding against ext/bowtie2/bt2_api.h.",
            std::mem::size_of::<Bt2BuildConfig>(),
            config.struct_size,
        );
    }

    /// Each integer knob `describe()` lists is refused, naming it, when it
    /// does not fit its C field (2^32 + 1 would wrap to 1), is not an
    /// integer, or (`nthreads`) is below 1: from the config alone, before
    /// the input is read or a build context created. `seed` is 64-bit.
    #[test]
    fn test_integer_knobs_refuse_other_values() {
        let params = Bowtie2BuildTool.describe().config_params;
        let integers: Vec<&str> = (params.iter())
            .filter(|p| p.param_type == "integer")
            .map(|p| p.name)
            .collect();
        assert_eq!(integers, ["nthreads", "seed", "offrate"]);
        for knob in integers {
            let mut refused = vec![serde_json::json!("4"), serde_json::json!(2.5)];
            if knob != "seed" {
                refused.push(serde_json::json!((1_i64 << 32) + 1));
            }
            if knob == "nthreads" {
                refused.extend([serde_json::json!(0), serde_json::json!(-1)]);
            }
            for v in refused {
                let mut config = serde_json::json!({"index_path": "/nonexistent/idx"});
                config[knob] = v.clone();
                match Bowtie2BuildTool.execute(&config, vec![]) {
                    Ok(_) => panic!("{knob}={v} accepted"),
                    Err(err) => assert!(err.contains(knob), "{knob}={v}: {err}"),
                }
            }
        }
    }

    /// A WebAssembly build without threads refuses `nthreads` above 1,
    /// naming the knob, rather than build on one thread.
    #[cfg(all(target_os = "emscripten", not(target_feature = "atomics")))]
    #[test]
    fn test_nthreads_above_one_refused_without_threads() {
        let config = serde_json::json!({"index_path": "/nonexistent/idx", "nthreads": 2});
        let Err(err) = Bowtie2BuildTool.execute(&config, vec![]) else {
            panic!("nthreads=2 accepted");
        };
        assert!(
            err.contains("nthreads") && err.contains("WebAssembly"),
            "expected the knob and the build named, got: {err}"
        );
    }

    /// The index of the simulated reference (`simulated_reference`) at the
    /// defaults: each file's SHA-256 is native Linux's, on every target.
    /// After a bowtie2 bump that changes them, the failure prints the
    /// hashes x86-64 Linux gives (`left`); an index holds no floating point,
    /// so a difference between targets is a bug, not a tolerance.
    #[test]
    fn test_simulated_reference_index_as_natively() {
        const EXPECTED: [(&str, &str); 6] = [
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
        let dir = scratch_dir();
        let index = build_index(&simulated_reference(), dir.path());
        let actual: Vec<(&str, String)> = (EXPECTED.iter())
            .map(|&(suffix, _)| {
                let bytes = std::fs::read(format!("{index}{suffix}")).unwrap();
                (suffix, format!("{:x}", sha2::Sha256::digest(bytes)))
            })
            .collect();
        let expected: Vec<(&str, String)> = (EXPECTED.iter())
            .map(|&(suffix, hash)| (suffix, hash.to_string()))
            .collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_describe_lists_all_params() {
        let tool = Bowtie2BuildTool;
        let desc = tool.describe();
        assert_eq!(desc.name, "bowtie2-build");
        for required in &[
            "index_path",
            "nthreads",
            "seed",
            "offrate",
            "packed",
            "verbose",
        ] {
            assert!(
                desc.config_params.iter().any(|p| p.name == *required),
                "describe() missing config param '{required}'"
            );
        }
        assert!(desc.outputs.is_empty(), "build emits no Arrow output");
    }

    #[test]
    fn test_missing_index_path() {
        // index_path is checked before the input: an input the reader
        // refuses still gives the index_path error.
        let tool = Bowtie2BuildTool;
        let refused = make_batch(&["chr1 dna"], &["ACGT"]);
        assert!(read_input(std::slice::from_ref(&refused)).is_err());
        let err = tool
            .execute(&serde_json::json!({}), vec![refused])
            .unwrap_err();
        assert!(err.contains("index_path"), "{err}");
    }

    /// A NUL byte in a name or a sequence is refused, naming its row: the
    /// C builder would read the FASTA record short.
    #[test]
    fn test_rejects_nul_byte() {
        let first = make_batch(&["chr1"], &["ACGT"]);
        for (name, seq, wanted) in [
            ("chr\0", "ACGT", "input row 2: name holds a NUL byte"),
            ("chr2", "AC\0GT", "input row 2: sequence holds a NUL byte"),
        ] {
            let batch = make_batch(&[name], &[seq]);
            match read_input(&[first.clone(), batch]) {
                Ok(_) => panic!("expected {wanted:?}, got Ok"),
                Err(e) => assert_eq!(e, wanted),
            }
        }
    }

    fn make_batch(names: &[&str], seqs: &[&str]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("sequence", DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(names.to_vec())),
                Arc::new(StringArray::from(seqs.to_vec())),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_rejects_name_with_newline() {
        let batch = make_batch(&["bad\nname"], &["ACGT"]);
        let err = match read_input(&[batch]) {
            Err(e) => e,
            Ok(_) => panic!("Expected error for name containing newline"),
        };
        assert!(err.contains("whitespace"), "Unexpected error: {err}");
    }

    #[test]
    fn test_rejects_name_with_space() {
        // bowtie2 silently truncates `chr1 dna:primary` to `chr1`. Detect
        // the bad input here so the user gets an explanation, not a quiet
        // mismatch between input names and aligned output names.
        let batch = make_batch(&["chr1 dna:primary"], &["ACGT"]);
        let err = match read_input(&[batch]) {
            Err(e) => e,
            Ok(_) => panic!("Expected error for name containing space"),
        };
        assert!(err.contains("whitespace"), "Unexpected error: {err}");
        assert!(err.contains("truncate"), "Error should explain why: {err}");
    }

    /// A null name or sequence is refused, naming its input row (1-based,
    /// counted across batches), not read as an empty string.
    #[test]
    fn test_rejects_null_name_or_sequence() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("sequence", DataType::Utf8, true),
        ]));
        let first = make_batch(&["chr1", "chr2"], &["ACGT", "ACGT"]);
        for (name, seq, wanted) in [
            (None, Some("ACGT"), "input row 3: null name"),
            (Some("chr3"), None, "input row 3: null sequence"),
        ] {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec![name])),
                    Arc::new(StringArray::from(vec![seq])),
                ],
            )
            .unwrap();
            match read_input(&[first.clone(), batch]) {
                Ok(_) => panic!("expected {wanted:?}, got Ok"),
                Err(e) => assert!(e.contains(wanted), "expected {wanted:?}, got: {e}"),
            }
        }
    }

    #[test]
    fn test_rejects_empty_name() {
        let batch = make_batch(&[""], &["ACGT"]);
        let err = match read_input(&[batch]) {
            Err(e) => e,
            Ok(_) => panic!("Expected error for empty name"),
        };
        assert!(err.contains("empty"), "Unexpected error: {err}");
    }

    #[test]
    fn test_collect_index_files_returns_existing() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().join("idx");
        let base_str = base.to_string_lossy().into_owned();
        // Create three of the six expected files
        for sfx in &[".1.bt2", ".2.bt2", ".rev.1.bt2"] {
            std::fs::write(format!("{base_str}{sfx}"), b"x").unwrap();
        }
        let files = collect_index_files(&base_str);
        assert_eq!(files.len(), 3);
        assert!(files.iter().any(|f| f.ends_with(".1.bt2")));
        assert!(files.iter().any(|f| f.ends_with(".2.bt2")));
        assert!(files.iter().any(|f| f.ends_with(".rev.1.bt2")));
    }
}
