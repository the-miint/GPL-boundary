//! FFI bindings shared between bowtie2_align and bowtie2_build.
//!
//! Both tools link the same libbowtie2 static archive and call into the
//! same C symbol set. Declaring `extern "C"` blocks separately in each
//! module would create two parallel signatures of the same symbol —
//! Rust does not type-check `extern "C"` declarations across crates or
//! modules, so a future signature change to `bt2_strerror` could silently
//! diverge between modules and corrupt the stack on call. Centralizing the
//! shared declarations here makes that impossible.

use crate::tools::{config_cint, thread_count, ThreadLimit};
use std::os::raw::{c_char, c_int};

/// bowtie2 **software** version reported by `GplTool::version()` for both
/// bowtie2-align and bowtie2-build: the submodule's `BOWTIE2_VERSION` file,
/// which `build.rs` reads and also compiles into the C library.
///
/// This is deliberately NOT the C **API** version (`BT2_API_VERSION_*` in
/// `bt2_api.h`) nor a per-tool `schema_version`. `version()`
/// reports the upstream tool version, matching `FASTTREE_VERSION`. The bowtie2
/// C API exposes no runtime version accessor (unlike prodigal's
/// `prodigal_version_string()`); if the submodule ever adds a `bt2_version()`
/// symbol, prefer querying it at runtime.
pub const BOWTIE2_VERSION: &str = env!("BOWTIE2_VERSION");

/// Both tools' `nthreads`, checked (`thread_count`); `None` when unset.
pub fn nthreads(config: &serde_json::Value) -> Result<Option<c_int>, String> {
    (config_cint(config, "nthreads")?)
        .map(|n| thread_count("nthreads", n, ThreadLimit::for_build(true)))
        .transpose()
}

/// Success return code shared by every bt2_*_run function.
pub const BT2_OK: c_int = 0;

extern "C" {
    /// Return a static string describing the BT2_ERR_* category for `code`.
    /// Never returns NULL. Safe to call from any thread.
    pub fn bt2_strerror(code: c_int) -> *const c_char;
}

#[cfg(test)]
mod tests {
    use crate::tools::bowtie2_align::Bowtie2AlignTool;
    use crate::tools::bowtie2_build::Bowtie2BuildTool;
    use crate::tools::GplTool;

    /// The version both tools report is the one the build read from the
    /// submodule, which is also the one compiled into the library.
    #[test]
    fn test_version_is_the_submodules() {
        let file = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/ext/bowtie2/BOWTIE2_VERSION"
        ));
        assert_eq!(option_env!("BOWTIE2_VERSION"), Some(file.trim()));
        assert_eq!(Bowtie2AlignTool.version(), file.trim());
        assert_eq!(Bowtie2BuildTool.version(), file.trim());
    }
}
