//! Fixtures for the fasttree tests: the 16S alignment from the fork's
//! test data, a PHYLIP reader, and a simulated alignment.

use std::path::PathBuf;
use std::sync::OnceLock;

/// Extract `16S500/16S.1.p` from `ext/fasttree/16S_500.tar.gz` to
/// `target/fasttree-testdata/16S.1.p` (once per process), returning the
/// extracted path.
///
/// Shells out to the system `tar` to avoid pulling `tar`+`flate2` crates
/// just for one fixture.  Tests panic if `tar` is not on `$PATH`. A
/// WebAssembly test binary cannot start a process: there the file must
/// already be extracted (`scripts/check-wasm.sh fasttree` does it), and
/// the tests panic if it is not.
pub fn extracted_16s_phylip() -> PathBuf {
    static PATH: OnceLock<PathBuf> = OnceLock::new();
    PATH.get_or_init(|| {
        let manifest_dir = env!("CARGO_MANIFEST_DIR");
        let tar_path = format!("{manifest_dir}/ext/fasttree/16S_500.tar.gz");
        let out_dir = PathBuf::from(format!("{manifest_dir}/target/fasttree-testdata"));
        std::fs::create_dir_all(&out_dir).expect("create target/fasttree-testdata");
        let out_path = out_dir.join("16S.1.p");
        if !out_path.exists() {
            if cfg!(target_os = "emscripten") {
                panic!(
                    "{} is missing: extract 16S500/16S.1.p from {tar_path} into {} \
                     (scripts/check-wasm.sh fasttree does)",
                    out_path.display(),
                    out_dir.display()
                );
            }
            let status = std::process::Command::new("tar")
                .args(["-xzf", &tar_path, "-C"])
                .arg(&out_dir)
                .args(["--strip-components=1", "16S500/16S.1.p"])
                .status()
                .expect("invoke tar");
            assert!(status.success(), "tar extraction of 16S.1.p failed");
        }
        out_path
    })
    .clone()
}

/// Parse an interleaved-PHYLIP alignment file into `(name, sequence)` pairs.
///
/// Header is " <n_seqs> <n_positions>". First block carries names in
/// columns 0–9 (right-padded); subsequent blocks are anonymous continuation
/// chunks. Spaces inside sequence chunks are stripped. Sequence characters
/// (gaps, IUPAC codes, etc.) are passed through verbatim and uppercased so
/// FastTree's nucleotide auto-detection sees a consistent alphabet.
///
/// Limitations (acceptable for our test fixture, not general-purpose):
/// - Names assumed ASCII: byte-indexed `&line[..10]` will panic on a
///   multi-byte UTF-8 boundary. Standard PHYLIP names are ASCII-only.
/// - Block boundaries are detected purely by blank lines; a stray
///   mid-block blank line (e.g., from a malformed file) silently
///   misaligns subsequent blocks.
pub fn parse_interleaved_phylip(path: &std::path::Path) -> Vec<(String, String)> {
    let raw = std::fs::read_to_string(path).expect("read PHYLIP file");
    let mut lines = raw.lines();
    let header = lines.next().expect("PHYLIP header line");
    let mut header_parts = header.split_whitespace();
    let n_seqs: usize = header_parts
        .next()
        .expect("n_seqs in header")
        .parse()
        .expect("n_seqs parse");
    let n_pos: usize = header_parts
        .next()
        .expect("n_pos in header")
        .parse()
        .expect("n_pos parse");

    let mut names: Vec<String> = Vec::with_capacity(n_seqs);
    let mut seqs: Vec<String> = vec![String::with_capacity(n_pos); n_seqs];

    let mut block_idx = 0usize;
    let mut row_in_block = 0usize;
    for line in lines {
        if line.trim().is_empty() {
            // Block separator.
            if row_in_block != 0 {
                assert_eq!(row_in_block, n_seqs, "incomplete PHYLIP block");
                block_idx += 1;
                row_in_block = 0;
            }
            continue;
        }
        let (name_part, seq_part) = if block_idx == 0 {
            // First block: cols 0–9 are the name (right-padded with spaces).
            assert!(line.len() > 10, "PHYLIP first-block line too short");
            (Some(line[..10].trim().to_string()), &line[10..])
        } else {
            (None, line)
        };
        if let Some(n) = name_part {
            names.push(n);
        }
        let chunk: String = seq_part
            .chars()
            .filter(|c| !c.is_whitespace())
            .map(|c| c.to_ascii_uppercase())
            .collect();
        seqs[row_in_block].push_str(&chunk);
        row_in_block += 1;
    }
    if row_in_block != 0 {
        assert_eq!(row_in_block, n_seqs, "trailing incomplete PHYLIP block");
    }

    assert_eq!(names.len(), n_seqs, "name count mismatch");
    for (i, s) in seqs.iter().enumerate() {
        assert_eq!(
            s.len(),
            n_pos,
            "seq {i} ({}) length {} != header n_pos {}",
            names[i],
            s.len(),
            n_pos
        );
    }
    names.into_iter().zip(seqs).collect()
}

/// Take the first `n` `(name, sequence)` pairs from an alignment.
pub fn subset_alignment(alignment: &[(String, String)], n: usize) -> Vec<(String, String)> {
    alignment.iter().take(n).cloned().collect()
}

/// A nucleotide alignment of `n_seqs` sequences named `s0`, `s1`, ...,
/// each `n_sites` long, evolved along a random tree: the first is random,
/// each later one copies a random earlier one, and every sequence then
/// redraws each site from ACGT with probability 1/20. Deterministic: the
/// generator is xorshift64 from a fixed state.
pub fn simulated_alignment(n_seqs: usize, n_sites: usize) -> Vec<(String, String)> {
    const ALPHABET: &[u8; 4] = b"ACGT";
    let mut state: u64 = 0x243F_6A88_85A3_08D3;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut seqs: Vec<Vec<u8>> = Vec::with_capacity(n_seqs);
    for i in 0..n_seqs {
        let mut seq: Vec<u8> = if i == 0 {
            (0..n_sites)
                .map(|_| ALPHABET[(next() & 3) as usize])
                .collect()
        } else {
            seqs[(next() % i as u64) as usize].clone()
        };
        for site in seq.iter_mut() {
            if next() % 100 < 5 {
                *site = ALPHABET[(next() & 3) as usize];
            }
        }
        seqs.push(seq);
    }
    (seqs.into_iter().enumerate())
        .map(|(i, seq)| (format!("s{i}"), String::from_utf8(seq).unwrap()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_phylip_extract_and_parse_16s_1() {
        let path = extracted_16s_phylip();
        assert!(path.exists(), "extraction did not produce file");
        let alignment = parse_interleaved_phylip(&path);
        // 16S.1.p header is "500 1287".
        assert_eq!(alignment.len(), 500);
        for (name, seq) in &alignment {
            assert!(!name.is_empty());
            assert_eq!(seq.len(), 1287, "seq for {name} has wrong length");
            // Alignment alphabet: {A,C,G,T,N,U,R,Y,S,W,K,M,B,D,H,V,-}.
            // We don't enforce the full IUPAC set; just sanity-check that
            // characters are uppercase and not whitespace.
            for c in seq.chars() {
                assert!(c.is_ascii_uppercase() || c == '-');
            }
        }

        let subset = subset_alignment(&alignment, 50);
        assert_eq!(subset.len(), 50);
        assert_eq!(subset[0], alignment[0]);
        assert_eq!(subset[49], alignment[49]);
    }
}
