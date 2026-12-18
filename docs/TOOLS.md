# The tools: Arrow schemas and config knobs

Each tool's input and output Arrow schemas, config knobs and `result` JSON
("Arrow schemas"), and FastTree's threads ("FastTree threads"). `gpl-boundary
--describe <tool>` gives a tool's whole surface, versioned as `docs/PROTOCOL.md`,
"CLI introspection" says.

## Arrow schemas

**FastTree input** (written by miint to shm_input):
- `name: Utf8` -- sequence identifier
- `sequence: Utf8` -- aligned sequence (all must be equal length)

A null name or sequence, or a NUL byte in either, is refused, naming the
input row.

**FastTree output** (written by gpl-boundary to shm_outputs, label "tree"; schema_version=2):
- `node_index: Int64` -- node index [0, n_nodes)
- `parent_index: Int64` (nullable) -- parent node's `node_index`; NULL for the root
- `edge_id: Int64` (nullable) -- inbound-edge join key (= `node_index` for non-root); NULL for the root. miint joins downstream tree-edge tables on this column.
- `branch_length: Float64` (nullable) -- NULL when the C library emits NaN
- `support: Float64` (nullable) -- SH-like local support [0, 1]; NULL when not computed (replaces the prior -1 sentinel)
- `n_children: Int32` -- 0 for tips
- `is_tip: Boolean` -- whether node is a tip (renamed from `is_leaf`)
- `name: Utf8` (nullable) -- tip name, NULL for internal nodes

**FastTree config knobs** (`describe_version=4`; full surface in
`gpl-boundary --describe fasttree`):

| Knob | Type | Default | Notes |
|---|---|---|---|
| `seq_type` | string | `"auto"` | `auto` / `nucleotide` / `protein` |
| `seed` | i64 | `314159` | RNG seed |
| `verbose` | bool | `false` | Routes the C log callback to stderr |
| `bootstrap` | i64 ≥ 0 | `1000` | SH-like local-support resamples; 0 disables |
| `nosupport` | bool | `false` | Synthesizes `bootstrap=0`; conflicts with `bootstrap > 0` |
| `pseudo` | bool | `false` | Gates `pseudo_weight` |
| `pseudo_weight` | f64 ≥ 0 | `1.0` (when `pseudo=true`) | Requires `pseudo=true` |
| `nni` | i64 ≥ 0 / null | auto (`4*log2(N)`) | ME-NNI rounds; null = library default |
| `spr` | i64 ≥ 0 | `2` | SPR rounds. `nni=0` does NOT auto-imply `spr=0` (literal-not-CLI) |
| `mlnni` | i64 ≥ 0 / null | auto (`2*log2(N)`) | ML-NNI rounds; 0 disables ML NNI |
| `mlacc` | i64 ≥ 1 | `1` | ML branch-length optimization rounds |
| `cat` | i64 ≥ 1 | `20` | CAT rate categories |
| `noml` | bool | `false` | Synthesizes `mlnni=0`; conflicts with `mlnni > 0` |
| `threads` | i64 ≥ 1 | `1` | OpenMP threads. See `FastTree threads` below |
| `model` | string | `"auto"` | `auto`/`jtt`/`lg`/`wag`/`jc`/`gtr`. Cross-type rejection vs `seq_type` |
| `gtrrates` | [f64;6] ≥ 0 | (estimated) | `[ac, ag, at, cg, ct, gt]`; only with `model="gtr"` |
| `gtrfreq` | [f64;4] ≥ 0 | (estimated) | `[A, C, G, T]`; only with `model="gtr"`. FastTree normalizes |
| `slow` | bool | `false` | Exhaustive NJ. Synthesizes `use_top_hits=0` to dodge the C library's `slow + tophits` assert. Mutually exclusive with `top=true` and explicit `topm` (the JSON adapter rejects, doesn't silently override). |
| `bionj` | bool | `false` | Weighted joins; conflicts with `nj=true` |
| `nj` | bool | `false` | Synthesizes `use_bionj=0`; conflicts with `bionj=true` |
| `top` | bool | `true` | Top-hits heuristic; conflicts with `notop=true` and `slow=true` |
| `notop` | bool | `false` | Synthesizes `use_top_hits=0`; conflicts with explicit `topm` |
| `topm` | f64 > 0 | `1.0` | sqrt(N) top-hits multiplier; conflicts with `slow=true`/`notop=true` |
| `quote` | bool | `false` | Sets `quote_names`. Not observable via the SOA→Arrow path; for future Newick-emitting clients |
| `fastest` | bool | `false` | **Rejected when `true`** (returns a JSON error response, not a tree). Library API exposes only a subset of CLI's `-fastest` (missing `tophitsRefresh`/`useTopHits2nd`); revisit when upstream catches up. |
| `gamma` | bool | `false` | Reports `gamma_log_lk` AND rescales every branch length by the fitted gamma factor. Topology (clade structure) unchanged; downstream consumers mixing gamma and non-gamma output will see different branch length numerics on the same tree. FastTree fits the gamma model after ML NNI over the rate categories, so `gamma=true` with `noml=true`, `mlnni=0` or `cat=1` is refused. |

The JSON adapter is **literal**: it does not replicate CLI auto-derivations (e.g. CLI's `-nni 0` setting `spr=0`, or `-fastest` clamping `nni` to 2). Cross-knob conflicts are surfaced as JSON errors, not silently downgraded. `fasttree_config_init` is called immediately before `apply_json_to_config`, so any knob the user omits sits at its C-library default.

**Not exposed** (require upstream `ext/fasttree` API additions; out
of scope for this engagement). Listed with the load-bearing
omission first:

- **`intree`** — the most consequential cut. miint's
  `phylogeny_fasttree` integration cannot ship a "refine an
  existing tree" workflow without it. The C API has no in-memory
  tree input; a Rust-side SOA→Newick translation was rejected as
  the wrong layer.
- The rest, alphabetically: `close`, `constraints`, `intree1`,
  `matrix`, `mllen`, `nocat`, `nomatrix`, `nome`, `rawdist`,
  `refresh`, `slownni`, `sprlength`, `trans`. None of these blocks
  miint's MVP scope on its own; revisit when upstream API support
  lands.

**Prodigal input** (written by miint to shm_input):
- `name: Utf8` -- contig identifier
- `sequence: Utf8` -- nucleotide sequence (different lengths allowed)

**Prodigal output** (schema_version=2): two shm outputs, `genes` then
`contigs`, written all or none (`arrow_ipc::ShmOutputs`). Values are the
CLI's (the GFF attributes and `-a` proteins).

Label "genes", one row per gene:
- `seq_index: Int32` -- the gene's contig, as `contigs.seq_index` (join key)
- `seq_name: Utf8` -- the gene's contig name
- `gene_index: Int32` -- 1-based within its contig (the CLI's ID is `<seqnum>_<gene_index>`)
- `begin: Int32` -- left coordinate (1-based, inclusive)
- `end: Int32` -- right coordinate (1-based, inclusive)
- `strand: Int32` -- +1 forward, -1 reverse
- `partial_left: Boolean` -- gene is partial at left edge
- `partial_right: Boolean` -- gene is partial at right edge
- `start_type: Int32` -- 0=ATG, 1=GTG, 2=TTG, 3=Edge
- `score: Float64` -- cscore + sscore (the CLI's `score=`)
- `cscore: Float64` -- coding score
- `sscore: Float64` -- start score
- `rscore: Float64` -- RBS score
- `uscore: Float64` -- upstream score
- `tscore: Float64` -- type score
- `confidence: Float64` -- gene confidence [50, 100]
- `gc_cont: Float64` -- per-gene GC content
- `rbs_motif: Utf8` (nullable) -- RBS motif; NULL where the CLI prints "None"
- `rbs_spacer: Utf8` (nullable) -- RBS spacer; NULL where the CLI prints "None"
- `protein: Utf8` -- the CLI's `-a` protein, unwrapped (`*` at a stop, no `M`/`*` at a partial end)

Label "contigs", one row per input contig, including contigs with no genes:
- `seq_index: Int32` -- 1-based position in the batch
- `seq_name: Utf8` -- contig name
- `length: Int32` -- contig length (input refused if Prodigal would drop a character, so it is the input's)
- `gc_content: Float64` -- the contig's GC fraction
- `model_gc_content: Float64` -- GC fraction of the model that called the genes, the bin's or the single-genome model's (the CLI's Model Data `gc_cont` is 100 times it; the GC in `model_desc` is rounded otherwise in bins 17, 38, 47 and 49)
- `translation_table: Int32` -- table the genes were called with (model's or bin's)
- `uses_sd: Boolean` -- that model or bin scores Shine-Dalgarno motifs
- `meta_bin: Int32` (nullable) -- metagenomic bin, 0..49; NULL in single-genome mode
- `model_desc: Utf8` (nullable) -- the bin's description (CLI `model=`); NULL in single-genome mode
- `n_genes: Int32` -- genes on the contig

The `result` JSON carries `n_genes`, `n_sequences` and, in single-genome
mode, `model` (`translation_table`, `uses_sd`, `gc_content`,
`start_weight`), as `prodigal-train` reports it.

**Prodigal config knobs** (`describe_version=5`):

| Knob | Type | Default | Notes |
|---|---|---|---|
| `meta_mode` | bool | `true` | Metagenomic bins; `false` = single-genome mode, which needs a model route below |
| `training_path` | string | – | Single-genome: a model file `prodigal-train` wrote, loaded once per worker; needs `training_sha256`; refuses `trans_table`/`start_weight`/`force_nonsd` (the model has them) |
| `training_sha256` | string | – | The model's SHA-256, as `prodigal-train` reports it (64 lowercase hex digits; uppercase is refused rather than given its own fingerprint); checked on load, part of the fingerprint |
| `train_on_batch` | bool | `false` | Single-genome without a model: train on each batch, which must hold a whole genome |
| `trans_table` | int | `11` | 4, 5, 9, 11, 13, 15, 21, 25, 26, 32 (NCBI codes Prodigal uses as NCBI defines them); metagenomic mode takes 11 only |
| `closed_ends` | bool | `false` | No genes off the edges; not stored in a model (nor by the CLI's `-t`): pass the value it was trained with to predict as the CLI does with `-c` |
| `mask_regions` | bool | `false` | Don't build genes across runs of N; not stored in a model either |
| `force_nonsd` | bool | `false` | Single-genome only |
| `start_weight` | float | `4.35` | Single-genome only (metagenomic mode takes the default) |
| `verbose` | bool | `false` | Library log to stderr |

The input is refused for an empty batch, a null name (naming the input
row), and, naming the contig, a null or empty sequence or a character
outside `A`..`z` (Prodigal would drop it, shifting every coordinate after
it).

**prodigal-train** (input as Prodigal's; no Arrow output): trains a
single-genome model on the batch's contigs (one whole genome) and writes it
to `training_path` in the CLI's `-t` format (byte-equal to the CLI's on
Linux; on macOS arm64 the bytes differ, the settings and predictions
don't). The write is atomic (temp file + rename in the same directory) and
follows a symlink to an existing file (a symlink to nothing is refused);
the file gets a new file's mode (0666 less the umask), also when it
replaces one; the directory must exist.
Knobs: `training_path` (required), `trans_table`, `closed_ends`,
`mask_regions`, `force_nonsd`, `start_weight`, `verbose` (as Prodigal's).
The `result` JSON: `training_path` (canonical), `training_sha256` (pass it
to `prodigal`), `model` (as Prodigal's result), `closed_ends` and
`mask_regions` as trained (pass `prodigal` the same), `n_sequences`,
`n_bases`, `elapsed_ms`.

**Bowtie2-align input** (written by miint to shm_input):
- `read_id: Utf8` -- read identifier
- `sequence1: Utf8` -- mate 1 (or unpaired) DNA sequence
- `sequence2: Utf8` (nullable) -- mate 2 sequence; absence or all-null = single-end
- `qual1: Utf8` (nullable) -- Phred+33 quality string; null = FASTA (default quality)
- `qual2: Utf8` (nullable) -- mate 2 quality string; null = FASTA

A null `read_id` or `sequence1`, or a NUL byte in any of the strings, is
refused, naming the input row. A batch without `qual2` counts as null
`qual2`; each quality column must be all null or all set across the input.
A `.` in a sequence is read as `N`, as bowtie2's FASTA and FASTQ parsers
read it. Refused, naming the input row, are the reads bowtie2's in-memory
parser would shorten, skip or fail the batch on without a reason: an empty
sequence, a sequence character other than a letter or `.`, a quality string
whose length differs from its read's, a quality character outside the
range bowtie2 reads (Phred+33's `!` to `~`, and DEL), and a tab in
`read_id`.

**Bowtie2-align output** (written by gpl-boundary to shm_outputs, label "alignments"; schema_version=2):
- `read_id: Utf8` -- read name (QNAME)
- `flags: UInt16` -- SAM flags
- `reference: Utf8` -- reference name (RNAME); * if unmapped
- `position: Int64` -- 1-based leftmost position; 0 if unmapped
- `stop_position: Int64` -- 1-based inclusive end on reference, derived from `position + reference-length(cigar) - 1`; 0 if unmapped. Computed in Rust (`cigar_reference_length`), not in the bowtie2 C API.
- `mapq: UInt8` -- mapping quality
- `cigar: Utf8` -- CIGAR string; * if unmapped
- `mate_reference: Utf8` -- mate reference name; * if unavailable
- `mate_position: Int64` -- mate position; 0 if unavailable
- `template_length: Int64` -- template length; 0 if unavailable
- `tag_as: Int32` (nullable) -- AS:i alignment score
- `tag_xs: Int32` (nullable) -- XS:i second-best score; NULL when bowtie2 emits the `INT32_MIN` "absent" sentinel
- `tag_ys: Int32` (nullable) -- YS:i mate alignment score; NULL on single-end or when mate is unaligned (bowtie2 sentinel `INT32_MIN`)
- `tag_xn: Int32` (nullable) -- XN:i ambiguous bases in covered reference; NULL when read is unmapped (SAM flag 0x4)
- `tag_xm: Int32` (nullable) -- XM:i mismatches; NULL when read is unmapped
- `tag_xo: Int32` (nullable) -- XO:i gap opens; NULL when read is unmapped
- `tag_xg: Int32` (nullable) -- XG:i gap extensions (incl. opens); NULL when read is unmapped
- `tag_nm: Int32` (nullable) -- NM:i edit distance
- `tag_yt: Utf8` (nullable) -- YT:Z pairing type (UU/CP/DP/UP)
- `tag_md: Utf8` (nullable) -- MD:Z mismatch string
- `tag_sa: Utf8` (nullable) -- SA:Z chimeric alignment; always NULL — bowtie2 does not emit SA. Carried for parity with HTSlib-based schemas.

Schema v2 (2026-05) added 7 columns to match the prior HTSlib-derived 21-column schema in `duckdb-miint`: `stop_position` (Rust-side CIGAR derive), `tag_sa` (always-null stub), and the five SAM tags `YS`/`XN`/`XM`/`XO`/`XG` that bowtie2 ships through `bt2_align_output_t` as of `ext/bowtie2` commit `7e3f900` (BT2 API v0.3).

Bowtie2-align requires `index_path` (path to pre-built `.bt2` index files) in
the config JSON. The output does not include `seq` or `qual` columns (caller
already has the reads). Paired-end mode is inferred from the `sequence2`
column. The tool has ~30 config parameters covering scoring, seeding,
paired-end behavior, effort, and SAM output options — see `--describe
bowtie2-align` for the full list. The mismatch penalty is a two-value
`--mp MAX,MIN` pair: `mismatch_penalty` sets MAX, `mismatch_penalty_min`
sets MIN. An unset side defaults to bowtie2's compiled-in value (MAX=6,
MIN=2); set both equal for a symmetric penalty (e.g. woltka's `1,1`). The
adapter rejects MIN > MAX before the C library sees it.

**Index memory-mapping (`--mm`) defaults on; caller-controllable since
`describe_version=5`.** `build_config` sets the C API's `memory_mapped = 1`
unless the request supplies `"memory_mapped": false`, and the knob is in the
`--describe` surface. The bowtie2 C API (v0.5) reconstructs
the FM-index per `bt2_align_run` rather than holding it resident — the
persistent-`Ebwt` fix was declined upstream as too complex — so `--mm` is the
mitigation: the per-batch reload becomes a page-cache mmap (minor faults)
instead of a whole-index read-copy. It defaults to on for that reason;
turning it off is a diagnostic lever (contrast the page-fault/RSS profile, e.g.
alongside the opt-in `metrics` object, `docs/PROTOCOL.md`, "Per-batch worker
telemetry"). Requires the `.bt2` files to stay on disk unmodified for the
worker's lifetime (caller-owned, already true).
On WebAssembly, see `CLAUDE.md`, "WebAssembly".

Commit `d35e377` (bt2 C API v0.4) also added four seeding knobs, now exposed
as config params (`describe_version=4`, later bumped to 5 — see below):
`lowseeds` (string, `-l/--lowseeds`),
`no_exact_upfront`, `no_1mm_upfront`, and `deterministic_seeds`
(`-d/--deterministic-seeds`). `deterministic_seeds` is the reproducible-seed
path: bowtie2 couples it with `report_all` + both upfront-disable flags and
rejects it alongside `k`. The adapter enforces that coupling at config-build
time with a knob-named error (like the `--mp` MIN>MAX check), before the C
library sees it.

**Bowtie2-build input** (written by miint to shm_input):
- `name: Utf8` -- sequence identifier
- `sequence: Utf8` -- DNA sequence (different lengths allowed)

Refused, naming the input row: a null name or sequence; an empty name; a
name holding whitespace or `>` (bowtie2 would cut the reference name at
it); a sequence holding a newline or `>`; a NUL byte in either.

**Bowtie2-build output**: no Arrow output. The `result` JSON carries:
- `elapsed_ms: integer` -- wall-clock build time
- `n_sequences: integer` -- sequences in input
- `n_bases: integer` -- total bases in input
- `index_files: array<string>` -- absolute paths of `.bt2` (or `.bt2l`) files written

Bowtie2-build requires `index_path` (output basename for `.bt2` files) in the
config JSON. The tool materializes the input Arrow batches to a tempfile FASTA
and then invokes bowtie2's C builder API on disk paths — the in-memory build
path is not yet exposed by the bowtie2 C API. Caller must ensure the parent
directory of `index_path` exists. Config knobs: `nthreads`, `seed`, `offrate`,
`packed`, `verbose` — see `--describe bowtie2-build`.

## FastTree threads

`build.rs` defines `-DOPENMP -fopenmp` for fasttree's `cc::Build` and
links the appropriate OpenMP runtime at link time (not on emscripten, which
has no OpenMP: there FastTree runs on one thread and `threads` above 1 is
refused):
- Linux: probes `-fopenmp` via `cc::Build::is_flag_supported` (panics
  with a remediation message if absent), then picks `gomp` (gcc) or
  `omp` (clang) based on `cc::Compiler::is_like_clang()`.
- macOS: locates Homebrew libomp via `brew --prefix libomp` with
  `/opt/homebrew/opt/libomp` and `/usr/local/opt/libomp` fallbacks;
  requires both `<omp.h>` and the actual `libomp.dylib`/`.a`.
  Fails fast (`brew install libomp`) if missing.

The `threads` JSON knob defaults to `1` regardless of the C library's
default (which would be `0`, meaning "consult `OMP_NUM_THREADS`").
Reproducibility-by-default; users explicitly opt in to parallelism.
At `threads=1`, OpenMP and non-OpenMP builds produce bit-equal trees
(the submodule team's fix at `2a6c14b` added a runtime
`omp_get_max_threads() == 1` gate on the `MLQuartetNNI` star-topology
override). At `threads > 1`, FastTree's parallel sections produce
floating-point non-determinism — same seed, same inputs, different
trees across thread counts. **Submodule pin must stay ≥ `2a6c14b`**
or the OpenMP build will diverge from the non-OpenMP build at one
thread.
