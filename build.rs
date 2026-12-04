use std::env;
use std::path::PathBuf;

fn main() {
    // One cargo feature per tool family; a build compiles only the
    // libraries of the families it enables.
    if feature_enabled("FASTTREE") {
        build_fasttree();
    }
    if feature_enabled("PRODIGAL") {
        build_prodigal();
    }
    if feature_enabled("BOWTIE2") {
        build_bowtie2();
    }
    link_math();
    if is_emscripten() {
        link_emscripten();
    }
}

/// Whether the target is WebAssembly through emscripten.
fn is_emscripten() -> bool {
    env::var("CARGO_CFG_TARGET_OS").unwrap_or_default() == "emscripten"
}

/// Whether the target has WebAssembly threads (the `atomics` target
/// feature, with which Rust's standard library is then built).
fn has_atomics() -> bool {
    (env::var("CARGO_CFG_TARGET_FEATURE").unwrap_or_default())
        .split(',')
        .any(|f| f == "atomics")
}

/// Flags every C and C++ object needs on emscripten: WebAssembly exception
/// handling, which Rust's standard library for this target is built with,
/// so no object falls back to emscripten's JavaScript exceptions; and, in a
/// build with threads, `-pthread`. Without it the objects still link, but
/// are compiled for a single thread: bowtie2 then refuses `nthreads` above 1.
fn emscripten_flags(build: &mut cc::Build) {
    if is_emscripten() {
        build.flag("-fwasm-exceptions");
        if has_atomics() {
            build.flag("-pthread");
        }
    }
}

/// Link flags every emscripten link of this crate needs: an 8 MiB stack
/// (emscripten's default of 64 KB is too small for these libraries; Prodigal's
/// training.c has a 558 KB frame), placed below static data, where an
/// overflow traps (emscripten places it there only in a build without
/// optimizations; above static data an overflow overwrites it); a heap
/// that grows on demand, up to emscripten's default maximum, 2 GiB
/// (`wasm/ABI.md` names it; setting it would change how emscripten sizes
/// the initial memory); and, in a build with threads, `-pthread`.
fn link_emscripten() {
    println!("cargo:rustc-link-arg=-sSTACK_SIZE=8MB");
    println!("cargo:rustc-link-arg=-Wl,--stack-first");
    println!("cargo:rustc-link-arg=-sALLOW_MEMORY_GROWTH=1");
    if has_atomics() {
        println!("cargo:rustc-link-arg=-pthread");
    }
}

/// Whether the cargo feature `name` (upper case, as cargo exports it) is on.
fn feature_enabled(name: &str) -> bool {
    env::var_os(format!("CARGO_FEATURE_{name}")).is_some()
}

/// Compile FastTree C sources into a static library.
/// Each submodule gets its own build function and separate .a output
/// to prevent symbol collisions between C libraries.
///
/// OpenMP: `-DOPENMP` activates the parallel pragmas + omp_lock_t fields
/// in `fasttree_internal.h`. Without it, `#pragma omp parallel for` is
/// dropped and `n_threads` from `FastTreeConfig` has no effect. The
/// submodule's `MLQuartetNNI` (since `2a6c14b`) gates its single-thread
/// override on `omp_get_max_threads() == 1` at runtime, so OpenMP and
/// non-OpenMP builds produce bit-equal trees at `n_threads=1`; parity
/// baselines are regenerated against the non-OpenMP `FastTree` binary.
/// See `GUIDANCE_PARITY_TESTS.md`. Emscripten builds are the non-OpenMP
/// build.
fn build_fasttree() {
    let dir = PathBuf::from("ext/fasttree");
    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();

    let mut build = cc::Build::new();
    build
        .file(dir.join("fasttree_core.c"))
        .file(dir.join("fasttree_api.c"))
        .include(&dir)
        .define("FASTTREE_NO_MAIN", None)
        .define("USE_DOUBLE", None)
        .flag("-fvisibility=hidden")
        .opt_level(3)
        .flag_if_supported("-finline-functions")
        .flag_if_supported("-funroll-loops")
        .warnings(false);
    emscripten_flags(&mut build);

    if target_os == "emscripten" {
        // No OpenMP runtime for WebAssembly: FastTree is built without
        // `-DOPENMP` and runs on one thread, and the adapter refuses
        // `threads` above 1.
    } else if target_os == "macos" {
        // Apple's clang ships without libomp. Probe Homebrew's libomp and
        // fail-fast if missing — `-fopenmp` would otherwise be silently
        // accepted by the preprocessor while the runtime symbols never
        // resolve, leaving `n_threads` a no-op without any error.
        //
        // Link libomp **statically** so the released binary has no runtime
        // dependency on a Homebrew-installed `libomp.dylib`. A dynamic
        // link bakes `/opt/homebrew/opt/libomp/lib/libomp.dylib` into
        // `LC_LOAD_DYLIB`, which makes the binary unusable on any macOS
        // box without Homebrew.
        //
        // We pass `libomp.a` as a positional linker arg rather than using
        // `cargo:rustc-link-lib=static=omp`. On Linux the `static=` kind
        // wraps the lib in `-Wl,-Bstatic ... -Wl,-Bdynamic` so GNU ld is
        // forced to pick the archive; Apple's ld has no `-Bstatic`/
        // `-Bdynamic` switch, so when both `libomp.a` and `libomp.dylib`
        // sit in the same Homebrew lib dir, ld silently picks the dylib
        // and the `static=` annotation is a no-op. A positional `.a`
        // path is unambiguous: ld treats it as "include this archive."
        // Homebrew's libomp formula ships `libomp.a` alongside the
        // dylib, and libomp's only transitive deps on macOS (pthread,
        // libm, libdl) live in libSystem.dylib — so the static archive
        // folds in cleanly with no further link additions.
        let libomp = locate_macos_libomp();
        build
            .define("OPENMP", None)
            .flag("-Xpreprocessor")
            .flag("-fopenmp")
            .include(libomp.join("include"));
        println!(
            "cargo:rustc-link-arg={}",
            libomp.join("lib/libomp.a").display()
        );
    } else {
        // Linux + other Unix: GCC and Clang both accept `-fopenmp` for
        // the *compiler* (it enables the pragmas + sets the omp_* macros),
        // but they ship different runtime libraries — GCC needs `gomp`,
        // Clang needs `omp`. Refusing `-fopenmp` outright is rare on
        // Linux but possible on minimal toolchains; treat it as
        // configuration error rather than letting the link fail with a
        // cryptic `__kmpc_*` undefined-symbol message.
        if !build.is_flag_supported("-fopenmp").unwrap_or(false) {
            panic!(
                "Compiler does not accept `-fopenmp`. FastTree's `threads` knob \
                 requires an OpenMP-capable C compiler. Install GCC, or a Clang \
                 with libomp headers, and re-run."
            );
        }
        build.define("OPENMP", None).flag("-fopenmp");
        let compiler = build.get_compiler();
        let runtime = if compiler.is_like_clang() {
            "omp"
        } else {
            "gomp"
        };
        println!("cargo:rustc-link-lib={runtime}");
    }

    build.compile("fasttree_c");

    // The library has no version function; its header defines the string.
    let header = std::fs::read_to_string(dir.join("fasttree.h")).expect("read fasttree.h");
    let version = (header.lines())
        .find_map(|l| l.strip_prefix("#define FASTTREE_VERSION_STRING"))
        .and_then(|rest| rest.split('"').nth(1))
        .expect("fasttree.h defines FASTTREE_VERSION_STRING");
    println!("cargo:rustc-env=FASTTREE_VERSION={version}");

    println!("cargo:rerun-if-changed=ext/fasttree/fasttree_core.c");
    println!("cargo:rerun-if-changed=ext/fasttree/fasttree_api.c");
    println!("cargo:rerun-if-changed=ext/fasttree/fasttree.h");
    println!("cargo:rerun-if-changed=ext/fasttree/fasttree_internal.h");
}

/// Find a usable Homebrew libomp installation on macOS, or panic with a
/// clear remediation message. Apple's clang does not ship libomp; without
/// this guard the build would either fail at link time with cryptic
/// `__kmpc_*` symbol errors, or — worse — succeed but leave OpenMP
/// pragmas as no-ops because `<omp.h>` isn't on the include path.
fn locate_macos_libomp() -> PathBuf {
    // `brew --prefix libomp` is the source of truth; fall back to the
    // standard Apple-Silicon and Intel-mac install prefixes if `brew`
    // isn't on PATH (e.g., a CI image with libomp installed manually).
    let candidates = [
        std::process::Command::new("brew")
            .args(["--prefix", "libomp"])
            .output()
            .ok()
            .and_then(|o| {
                if o.status.success() {
                    String::from_utf8(o.stdout)
                        .ok()
                        .map(|s| PathBuf::from(s.trim()))
                } else {
                    None
                }
            }),
        Some(PathBuf::from("/opt/homebrew/opt/libomp")),
        Some(PathBuf::from("/usr/local/opt/libomp")),
    ];
    // Require both the header AND the static archive. We link libomp
    // statically (see `build_fasttree`) so a prefix that only has
    // `libomp.dylib` is not usable. Homebrew's libomp formula ships
    // both, so a normal `brew install libomp` satisfies this; an
    // unusual half-install would otherwise pass an `is_dir()` check
    // and fail later with cryptic `__kmpc_*` errors at link time.
    for p in candidates.into_iter().flatten() {
        if p.join("include/omp.h").is_file() && p.join("lib/libomp.a").is_file() {
            return p;
        }
    }
    panic!(
        "OpenMP static archive (libomp.a) not found on macOS. Install with:\n\
         \n    brew install libomp\n\n\
         FastTree needs OpenMP to honor the `threads` config knob, and we \
         link it statically so the resulting binary has no runtime dependency \
         on Homebrew. Checked: `brew --prefix libomp`, /opt/homebrew/opt/libomp, \
         /usr/local/opt/libomp."
    );
}

/// Compile Prodigal C sources into a static library: training.c at -O0, the
/// rest at -O3.
fn build_prodigal() {
    let dir = PathBuf::from("ext/prodigal");
    let prodigal = || {
        let mut build = cc::Build::new();
        build
            .include(&dir)
            .define("PRODIGAL_NO_MAIN", None)
            .flag("-fvisibility=hidden")
            // As the fork's Makefile: without it aarch64 fuses multiply-adds
            // and prints some scores differently from x86-64 in the last
            // digit.
            .flag("-ffp-contract=off")
            .warnings(false);
        emscripten_flags(&mut build);
        build
    };

    // training.c holds the 50 metagenomic models, each built from constant
    // tables and copied out, and reads and writes a model file: nothing an
    // optimizer speeds up. gcc 15.2 (Ubuntu 26.04) at -O1 to -O3 did not
    // finish compiling it in 10 minutes; at -O0 it takes 15 s. At -O0 the 50
    // models are byte-identical to the -O3 build's (gcc 14.2), the object is
    // 0.16 MB larger, and its largest stack frame (558 KB, on a worker
    // thread's 2 MiB default stack) grows by 16 B.
    // CFLAGS from the environment come after this flag (cc's order), so an
    // -O there applies to training.c too.
    let training = prodigal()
        .file(dir.join("training.c"))
        .opt_level(0)
        .compile_intermediates();

    prodigal()
        .objects(training)
        .file(dir.join("dprog.c"))
        .file(dir.join("gene.c"))
        .file(dir.join("metagenomic.c"))
        .file(dir.join("node.c"))
        .file(dir.join("sequence.c"))
        .file(dir.join("prodigal_api.c"))
        // -O3 alone, as the fork's Makefile: -funroll-loops (with
        // -finline-functions, FastTree's flags, copied here once) made
        // metagenomic mode 46% slower (E. coli 12.4 s → 18.1 s, the same
        // output; -finline-functions alone changes nothing at -O3).
        .opt_level(3)
        .compile("prodigal_c");

    // The whole submodule, so a source added or removed upstream is seen
    println!("cargo:rerun-if-changed=ext/prodigal");
}

/// Compile bowtie2 C++11 sources into a static library.
///
/// Bowtie2 is C++11 with extern "C" API wrappers (bt2_api.h). We compile the
/// combined library (aligner + builder) so that tests can use bt2_build_* to
/// create index fixtures without shipping binary index files.
fn build_bowtie2() {
    let dir = PathBuf::from("ext/bowtie2");

    // The library has no version function; the submodule keeps its version in
    // a file. The C++ build and the adapters both take it from there.
    let version =
        std::fs::read_to_string(dir.join("BOWTIE2_VERSION")).expect("read BOWTIE2_VERSION");
    let version = version.trim();
    println!("cargo:rustc-env=BOWTIE2_VERSION={version}");

    // SEARCH_CPPS from CMakeLists.txt (32 files)
    let search_files: Vec<PathBuf> = [
        "qual.cpp",
        "pat.cpp",
        "sam.cpp",
        "read_qseq.cpp",
        "aligner_seed_policy.cpp",
        "aligner_seed.cpp",
        "aligner_seed2.cpp",
        "aligner_sw.cpp",
        "aligner_sw_driver.cpp",
        "aligner_cache.cpp",
        "aligner_result.cpp",
        "ref_coord.cpp",
        "mask.cpp",
        "pe.cpp",
        "aln_sink.cpp",
        "dp_framer.cpp",
        "scoring.cpp",
        "presets.cpp",
        "unique.cpp",
        "simple_func.cpp",
        "random_util.cpp",
        "aligner_bt.cpp",
        "sse_util.cpp",
        "aligner_swsse.cpp",
        "outq.cpp",
        "aligner_swsse_loc_i16.cpp",
        "aligner_swsse_ee_i16.cpp",
        "aligner_swsse_loc_u8.cpp",
        "aligner_swsse_ee_u8.cpp",
        "aligner_driver.cpp",
        "bowtie_main.cpp",
        "bt2_search.cpp",
    ]
    .iter()
    .map(|f| dir.join(f))
    .collect();

    // API + build files for combined library (8 files)
    let combined_files: Vec<PathBuf> = [
        "bt2_api.cpp",
        "bt2_api_common.cpp",
        "bt2_sam_parse.cpp",
        "aln_sink_columnar.cpp",
        "bt2_build.cpp",
        "diff_sample.cpp",
        "bowtie_build_main.cpp",
        "bt2_build_api.cpp",
    ]
    .iter()
    .map(|f| dir.join(f))
    .collect();

    // SHARED_CPPS from CMakeLists.txt (14 files)
    let shared_files: Vec<PathBuf> = [
        "ccnt_lut.cpp",
        "ref_read.cpp",
        "alphabet.cpp",
        "shmem.cpp",
        "edit.cpp",
        "bt2_idx.cpp",
        "bt2_io.cpp",
        "bt2_locks.cpp",
        "bt2_util.cpp",
        "reference.cpp",
        "ds.cpp",
        "multikey_qsort.cpp",
        "limit.cpp",
        "random_source.cpp",
    ]
    .iter()
    .map(|f| dir.join(f))
    .collect();

    let mut build = cc::Build::new();
    build.cpp(true);
    build.std("c++11");

    for f in &search_files {
        build.file(f);
    }
    for f in &combined_files {
        build.file(f);
    }
    for f in &shared_files {
        build.file(f);
    }

    build
        .include(&dir)
        .include(dir.join("third_party"))
        .define("BT2_NO_MAIN", None)
        .define("BT2_BUILD_NO_MAIN", None)
        .define("BOWTIE2", None)
        .define("_LARGEFILE_SOURCE", None)
        .define("_FILE_OFFSET_BITS", Some("64"))
        .define("_GNU_SOURCE", None)
        .define("NDEBUG", None)
        .define("NO_SPINLOCK", None)
        .define("WITH_QUEUELOCK", Some("1"))
        // Version and stub build strings (only used in guarded showVersion paths)
        .define("BOWTIE2_VERSION", Some(format!("\"{version}\"").as_str()))
        .define("BUILD_HOST", Some("\"embedded\""))
        .define("BUILD_TIME", Some("\"embedded\""))
        .define("COMPILER_VERSION", Some("\"embedded\""))
        .define("COMPILER_OPTIONS", Some("\"embedded\""));
    emscripten_flags(&mut build);

    if is_emscripten() {
        // As the fork's own WebAssembly build: C++ exceptions (cc turns them
        // off for wasm32), no memory-mapped index (no `BOWTIE_MM`; the
        // adapter refuses `memory_mapped`), SSE2 intrinsics on WebAssembly
        // SIMD, and zlib from emscripten's port.
        build
            .flag("-fexceptions")
            .flag("-msse2")
            .flag("-msimd128")
            .flag("-sUSE_ZLIB=1");
    } else {
        build.define("BOWTIE_MM", None);
    }

    // Architecture-specific flags
    let target_arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_default();
    if target_arch == "x86_64" {
        build.flag_if_supported("-msse2");
        build.define("POPCNT_CAPABILITY", None);
    } else if matches!(
        target_arch.as_str(),
        "aarch64" | "arm" | "s390x" | "powerpc64"
    ) {
        build.flag_if_supported("-fopenmp-simd");
    }

    // Hide all C++ symbols — only the extern "C" bt2_* API is needed by Rust.
    // Without this, C++ template instantiations (SStringExpandable, EList, etc.)
    // leak into the Rust binary's symbol table and collide with system/runtime
    // symbols on macOS aarch64, causing SIGSEGV in worker threads.
    build
        .flag("-fvisibility=hidden")
        .flag("-fvisibility-inlines-hidden")
        .opt_level(3)
        .flag_if_supported("-funroll-loops")
        .warnings(false)
        .compile("bowtie2_cpp");

    // After bowtie2_cpp, which references them: zlib (dynamic; every supported
    // platform ships one, and emscripten links its port) and pthreads on
    // Linux. cc's compile() already emits the C++ runtime link for a
    // cpp(true) build.
    if is_emscripten() {
        println!("cargo:rustc-link-arg=-sUSE_ZLIB=1");
        // emcc ignores the `-lstdc++` cc asks for and links libc++ only
        // when linking as C++, which rustc's `emcc` link is not by default.
        println!("cargo:rustc-link-arg=-sDEFAULT_TO_CXX=1");
    } else {
        println!("cargo:rustc-link-lib=z");
    }
    if env::var("CARGO_CFG_TARGET_OS").unwrap_or_default() == "linux" {
        println!("cargo:rustc-link-lib=pthread");
    }

    // Rebuild if any source in the submodule changes. With 54 compiled files,
    // directory-level tracking is more practical than listing each one.
    println!("cargo:rerun-if-changed=ext/bowtie2");
}

/// Link libm on Linux (required for math functions in C submodules).
/// macOS includes libm symbols in libSystem.dylib, which is always linked.
fn link_math() {
    if env::var("CARGO_CFG_TARGET_OS").unwrap_or_default() == "linux" {
        println!("cargo:rustc-link-lib=m");
    }
}
