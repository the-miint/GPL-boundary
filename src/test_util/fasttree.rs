//! Fixtures and checks for the fasttree tests: the 16S alignment from the
//! fork's test data, a PHYLIP reader, a simulated alignment, the trees
//! native FastTree gives for them, and the tree output as Newick.

use super::{column, XorShift64};
use arrow::array::{Array, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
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

/// An alignment's (name, sequence) pairs as FastTree's input.
pub fn alignment_batch(alignment: &[(String, String)]) -> RecordBatch {
    let names: Vec<&str> = alignment.iter().map(|(name, _)| name.as_str()).collect();
    let seqs: Vec<&str> = alignment.iter().map(|(_, seq)| seq.as_str()).collect();
    let columns: Vec<arrow::array::ArrayRef> = vec![
        std::sync::Arc::new(StringArray::from(names)),
        std::sync::Arc::new(StringArray::from(seqs)),
    ];
    let schema = std::sync::Arc::new(crate::tools::fasttree::input_schema());
    RecordBatch::try_new(schema, columns).unwrap()
}

/// A nucleotide alignment of `n_seqs` sequences named `s0`, `s1`, ...,
/// each `n_sites` long, evolved along a random tree: the first is random,
/// each later one copies a random earlier one, and every sequence then
/// redraws each site from ACGT with probability 1/20. Deterministic
/// (`XorShift64`).
pub fn simulated_alignment(n_seqs: usize, n_sites: usize) -> Vec<(String, String)> {
    let mut rng = XorShift64(0x243F_6A88_85A3_08D3);
    let mut seqs: Vec<Vec<u8>> = Vec::with_capacity(n_seqs);
    for i in 0..n_seqs {
        let mut seq: Vec<u8> = if i == 0 {
            (0..n_sites).map(|_| rng.base()).collect()
        } else {
            seqs[(rng.next() % i as u64) as usize].clone()
        };
        for site in seq.iter_mut() {
            if rng.next() % 100 < 5 {
                *site = rng.base();
            }
        }
        seqs.push(seq);
    }
    (seqs.into_iter().enumerate())
        .map(|(i, seq)| (format!("s{i}"), String::from_utf8(seq).unwrap()))
        .collect()
}

/// The tree of the first 50 sequences of `16S.1.p` (`extracted_16s_phylip`,
/// `subset_alignment`) at `{"seq_type": "nucleotide", "seed": 12345}`, as
/// native FastTree prints it, support values included.
///
/// Regenerated with conda's `fasttree=2.2.0`:
///   conda run -n fasttree FastTree -nt -seed 12345 \
///       target/scratch/16S.1.50seq.fasta
/// where `target/scratch/16S.1.50seq.fasta` was produced by
///   python3 scripts/subset-phylip-to-fasta.py 50 \
///       < target/fasttree-testdata/16S.1.p
///
/// A test of it that drifts means our linked `ext/fasttree` library has
/// diverged from upstream FastTree: investigate before regenerating.
pub const FASTTREE_16S_50_NEWICK: &str = "((10607:0.108728183,1828:0.122617756)0.968:0.029784172,((((112138:0.033883874,11326:0.060069834)1.000:0.139823276,(72728:0.469274735,(2181:0.170590261,(77434:0.082689947,(99565:0.092547907,101540:0.104777748)0.801:0.027296752)0.978:0.045947821)0.997:0.073100991)0.890:0.044420886)0.922:0.017371404,((105325:0.067027677,11179:0.058740204)1.000:0.135281789,(((109612:0.038444192,(52575:0.041602501,19103:0.029245209)0.825:0.010775536)1.000:0.071852375,((69848:0.052322287,(8071:0.038960071,((102957:0.036993227,(37204:0.032886181,(9944:0.010841675,9669:0.016835590)0.944:0.009614309)1.000:0.031400631)0.969:0.017801804,(75690:0.052930806,114738:0.048955244)0.188:0.004986093)1.000:0.051618818)0.926:0.026253833)0.890:0.016831614,72638:0.036015850)0.501:0.012705519)0.999:0.048395482,(111880:0.082925522,(29930:0.067479705,((100639:0.061363527,(54630:0.028632074,65474:0.058988375)0.981:0.023574978)0.063:0.007656523,(89315:0.034813563,(5903:0.034324338,101793:0.046061462)1.000:0.116234675)0.461:0.010309408)0.995:0.029255734)0.611:0.023606761)1.000:0.038934525)0.293:0.011670275)0.322:0.015313215)0.916:0.013617425,38854:0.119745452)0.925:0.012283122,(((109556:0.094712097,(83619:0.093304494,(40531:0.116098375,104854:0.036481237)0.988:0.026154190)0.861:0.013688556)0.964:0.022623573,(16077:0.122036067,(92528:0.125166108,(102607:0.120186435,(84810:0.012379015,3353:0.009442461)1.000:0.064244782)1.000:0.061086276)0.614:0.021412930)0.841:0.024118426)0.688:0.017162443,((103543:0.090887321,(78515:0.081205030,114176:0.179495854)0.994:0.040873948)0.997:0.048795167,(114317:0.128771221,((100492:0.037183916,104661:0.039529991)0.251:0.007801462,((25310:0.014386300,100957:0.035791254)0.877:0.005488228,22197:0.059582638)0.602:0.005619043)1.000:0.080180535)0.091:0.017948287)0.500:0.017997704)0.921:0.015062351);\n";

/// The tree of the simulated alignment (`simulated_alignment(60, 600)`) at
/// the adapter's defaults, with each node's children in the order the C
/// library writes them, and its
/// log-likelihood: the output on x86-64 Linux (gcc). `assert_simulated_tree`
/// checks a tree against them.
pub const SIMULATED_NEWICK: &str = "(((s17:0.000000005,s31:0.044300198)1.000:0.044275331,s19:0.039035554)0.879:0.000000005,((s11:0.000000005,((s12:0.000000005,(s45:0.048525743,s18:0.036610236)0.726:0.000000005)1.000:0.035491869,(s14:0.000000005,((s25:0.000556649,s50:0.029989752)1.000:0.042654882,(s21:0.000000005,(s36:0.000000005,(s47:0.044132968,(s53:0.000000005,(s56:0.002086604,s58:0.058592459)1.000:0.047538871)1.000:0.040010687)0.000:0.000000005)1.000:0.024690005)0.412:0.002397569)1.000:0.038351156)1.000:0.051769704)0.744:0.001505468)1.000:0.030700138,((s7:0.000000005,(s20:0.037879375,s29:0.049082712)0.913:0.000000005)0.989:0.000000005,s10:0.040031480)1.000:0.036320946)0.736:0.001850489,(((s6:0.030308218,(s27:0.000000005,(s42:0.000000005,s44:0.038241541)1.000:0.024606069)1.000:0.034452528)0.754:0.001837142,((s9:0.000000005,((s16:0.000000005,s57:0.044250065)0.999:0.037388407,(s40:0.034760007,((s24:0.000000005,s51:0.037405691)1.000:0.028940763,s22:0.000000005)0.000:0.000000005)0.999:0.030877127)0.743:0.001593312)1.000:0.039575692,((s5:0.003464763,s13:0.032468247)1.000:0.036192241,(s0:0.000000006,(s1:0.044474961,((s2:0.000000005,(((s3:0.000000005,((s15:0.036971719,s37:0.059423187)0.904:0.000000005,((s30:0.000160134,s33:0.055209621)1.000:0.057308248,((s23:0.001827999,s28:0.035392969)1.000:0.050839074,(s8:0.000000005,(s26:0.000000005,((s32:0.001848947,s54:0.026542900)1.000:0.034743640,(s34:0.000000005,(s41:0.000000005,s48:0.045363995)1.000:0.044516715)1.000:0.046588726)0.761:0.000000005)1.000:0.026554847)1.000:0.045216670)0.379:0.004058363)0.908:0.000000005)0.000:0.000000005)0.883:0.000000005,(s39:0.055056656,((s49:0.000000005,s55:0.033492846)1.000:0.039502092,(s35:0.000000005,(s59:0.052327489,(s38:0.000000005,s43:0.042567547)0.763:0.002934489)1.000:0.032148201)0.721:0.000000005)1.000:0.047316539)0.427:0.002871090)1.000:0.051063189,s46:0.044065193)0.881:0.007494718)1.000:0.053904061,s52:0.056581929)0.742:0.001538959)0.209:0.000000005)0.756:0.002333702)1.000:0.040227992)0.926:0.000000006)0.791:0.000000005,s4:0.000000005)0.000:0.000000005);\n";
pub const SIMULATED_LOG_LK: f64 = -10930.437394140266;

/// Assert that `newick` and `log_lk` are the simulated alignment's tree, as
/// native Linux gives it on every target: `expected` is `SIMULATED_NEWICK`,
/// for a tree whose children are in the order the C library writes them,
/// or its `canonical_newick`,
/// for one `tree_newick` wrote. The same names, structure and branch
/// lengths (as the Newick prints them), a log-likelihood within
/// `LOG_LK_BOUND` of `SIMULATED_LOG_LK`, and support values that differ by
/// at most one of the 1000 SH-like resamples. Under node the log-likelihood
/// is bit-equal and one support value differs by one resample (0.791
/// natively, 0.792); the 16S parity tests are exact there. Another libm, or
/// fused multiply-adds (macOS arm64), may move the log-likelihood's last
/// bits: the bound allows that and nothing a change to the tree would do. A
/// failure prints the tree it got.
pub fn assert_simulated_tree(newick: &str, log_lk: f64, expected: &str) {
    const LOG_LK_BOUND: f64 = 1e-6;
    const RESAMPLES: f64 = 1000.0;
    let (support, length) =
        newick_deviation(newick, expected).unwrap_or_else(|e| panic!("{e}; tree: {newick}"));
    assert!(
        (support * RESAMPLES).round() <= 1.0,
        "a support value differs by {support}; tree: {newick}"
    );
    assert!(
        length == 0.0,
        "a branch length differs by {length}; tree: {newick}"
    );
    assert!(
        (log_lk - SIMULATED_LOG_LK).abs() <= LOG_LK_BOUND,
        "log-likelihood {log_lk:?}, expected {SIMULATED_LOG_LK:?}"
    );
}

/// A node of a tree as Newick writes it: a tip's name or an inner node's
/// support (the text after its `)`, if any), its branch length's text (none
/// for the root), and its children, in the order written.
struct Node {
    label: String,
    length: Option<String>,
    children: Vec<Node>,
}

impl Node {
    /// The smallest tip name under the node (its own, for a tip).
    fn first_tip(&self) -> &str {
        (self.children.iter().map(Node::first_tip).min()).unwrap_or(&self.label)
    }

    /// The node with the children of every node under it, its own
    /// included, in the order of the smallest tip name under each.
    fn sorted(mut self) -> Self {
        self.children = self.children.into_iter().map(Node::sorted).collect();
        (self.children).sort_by(|a, b| a.first_tip().cmp(b.first_tip()));
        self
    }

    fn write(&self, out: &mut String) {
        if !self.children.is_empty() {
            out.push('(');
            for (i, child) in self.children.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                child.write(out);
            }
            out.push(')');
        }
        out.push_str(&self.label);
        if let Some(length) = &self.length {
            out.push(':');
            out.push_str(length);
        }
    }

    /// The tree as Newick, ended as the C library ends it (`;` and a line
    /// break).
    fn newick(&self) -> String {
        let mut out = String::new();
        self.write(&mut out);
        out + ";\n"
    }

    /// Read a node, and every node under it, from the start of `text`,
    /// which it advances past them.
    fn read(text: &mut &str) -> Self {
        let mut children = Vec::new();
        if let Some(rest) = text.strip_prefix('(') {
            *text = rest;
            loop {
                children.push(Node::read(text));
                let (next, rest) = text.split_at(1);
                *text = rest;
                match next {
                    "," => {}
                    ")" => break,
                    other => panic!("Newick: {other:?} where `,` or `)` belongs"),
                }
            }
        }
        let word = |text: &mut &str| {
            let end = text.find(|c| "(),:;".contains(c)).unwrap_or(text.len());
            let (word, rest) = text.split_at(end);
            *text = rest;
            word.to_string()
        };
        let label = word(text);
        let length = text.strip_prefix(':').map(|rest| {
            *text = rest;
            word(text)
        });
        Node {
            label,
            length,
            children,
        }
    }

    /// The largest differences between the support values of `self` and
    /// `expected`, and between their branch lengths, or where their names
    /// or structure first differ.
    fn deviation(&self, expected: &Node) -> Result<(f64, f64), String> {
        let at = expected.first_tip();
        // A NaN (`nan`) is equal only to a NaN.
        let difference = |a: &str, e: &str| -> Result<f64, String> {
            let number = |text: &str| -> Result<f64, String> {
                text.parse()
                    .map_err(|err| format!("at {at}: {text:?}: {err}"))
            };
            match (number(a)?, number(e)?) {
                (a, e) if a.is_nan() && e.is_nan() => Ok(0.0),
                (a, e) if a.is_nan() || e.is_nan() => Err(format!("at {at}: {a}, expected {e}")),
                (a, e) => Ok((a - e).abs()),
            }
        };
        let (mut support, mut length) = (0f64, 0f64);
        if self.children.len() != expected.children.len() {
            return Err(format!(
                "the node over {at} has {} children, expected {}",
                self.children.len(),
                expected.children.len()
            ));
        }
        if self.children.is_empty() {
            if self.label != expected.label {
                return Err(format!("tip {}, expected {at}", self.label));
            }
        } else if self.label.is_empty() != expected.label.is_empty() {
            return Err(format!("the node over {at}: support {:?}", self.label));
        } else if !self.label.is_empty() {
            support = difference(&self.label, &expected.label)?;
        }
        match (&self.length, &expected.length) {
            (Some(a), Some(e)) => length = difference(a, e)?,
            (None, None) => {}
            _ => return Err(format!("the node over {at}: a branch length differs")),
        }
        for (child, expected) in self.children.iter().zip(&expected.children) {
            let (s, l) = child.deviation(expected)?;
            (support, length) = (support.max(s), length.max(l));
        }
        Ok((support, length))
    }
}

/// The tree `newick` holds, and the text after it.
fn read_tree(newick: &str) -> (Node, &str) {
    let mut text = newick;
    let root = Node::read(&mut text);
    (root, text)
}

/// The largest differences between two Newick strings' support values
/// and between their branch lengths, or where their names or structure,
/// the order of each node's children included, or the text after the tree
/// first differ.
pub fn newick_deviation(actual: &str, expected: &str) -> Result<(f64, f64), String> {
    let ((actual, actual_end), (expected, expected_end)) = (read_tree(actual), read_tree(expected));
    if actual_end != expected_end {
        return Err(format!(
            "the tree ends {actual_end:?}, expected {expected_end:?}"
        ));
    }
    actual.deviation(&expected)
}

/// `newick` (one tree, ended by `;`) with each node's children in the
/// order of the smallest tip name under each: the form `tree_newick`
/// writes, so that trees compare as trees whose children have no order.
pub fn canonical_newick(newick: &str) -> String {
    let (root, end) = read_tree(newick);
    assert_eq!(end.trim_end(), ";", "Newick: the tree ends before {end:?}");
    root.sorted().newick()
}

/// FastTree's tree output as Newick: as the C library writes a tree
/// (support values to 3 places, where there is one, and branch lengths to
/// 9; none on the root), with each node's children in `canonical_newick`'s
/// order, which the output does not record. Checks the columns Newick does
/// not show: `node_index` is the row, `edge_id` is the node's index but
/// null on the root, `n_children` counts the node's children, and a node
/// is a tip, with a name, exactly when it has no children.
pub fn tree_newick(tree: &RecordBatch) -> String {
    let index = column::<Int64Array>(tree, "node_index");
    let parent = column::<Int64Array>(tree, "parent_index");
    let edge = column::<Int64Array>(tree, "edge_id");
    let length = column::<Float64Array>(tree, "branch_length");
    let support = column::<Float64Array>(tree, "support");
    let n_children = column::<Int32Array>(tree, "n_children");
    let is_tip = column::<BooleanArray>(tree, "is_tip");
    let name = column::<StringArray>(tree, "name");
    let n = tree.num_rows();
    let mut children = vec![Vec::new(); n];
    let mut root = None;
    for row in 0..n {
        assert_eq!(index.value(row), row as i64, "node_index of row {row}");
        if parent.is_null(row) {
            assert!(edge.is_null(row), "the root's edge_id");
            assert!(root.replace(row).is_none(), "a second root, row {row}");
        } else {
            assert!(edge.is_valid(row), "a null edge_id on row {row}");
            assert_eq!(edge.value(row), row as i64, "edge_id of row {row}");
            children[parent.value(row) as usize].push(row);
        }
    }
    for (row, under) in children.iter().enumerate() {
        let count = under.len();
        assert_eq!(
            n_children.value(row) as usize,
            count,
            "n_children of row {row}"
        );
        assert_eq!(is_tip.value(row), count == 0, "is_tip of row {row}");
        assert_eq!(name.is_null(row), count > 0, "name of row {row}");
    }
    fn node(row: usize, columns: &Columns, children: &[Vec<usize>]) -> Node {
        let (parent, length, support, name) = columns;
        let is_root = parent.is_null(row);
        let label = if children[row].is_empty() {
            name.value(row).to_string()
        } else if is_root || support.is_null(row) {
            String::new()
        } else {
            format!("{:.3}", support.value(row))
        };
        let length = (!is_root).then(|| match length.is_null(row) {
            true => "nan".to_string(),
            false => format!("{:.9}", length.value(row)),
        });
        let children = (children[row].iter())
            .map(|&c| node(c, columns, children))
            .collect();
        Node {
            label,
            length,
            children,
        }
    }
    type Columns<'a> = (
        &'a Int64Array,
        &'a Float64Array,
        &'a Float64Array,
        &'a StringArray,
    );
    let columns = (parent, length, support, name);
    node(root.expect("a root"), &columns, &children)
        .sorted()
        .newick()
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

    /// `newick_deviation` reports number drift, and refuses a change to a
    /// name, the structure, the children's order or the tree's end.
    #[test]
    fn test_newick_deviation() {
        let tree = "((a:0.1,b:0.2)0.900:0.3,c:0.4);\n";
        let (support, length) = newick_deviation(tree, tree).unwrap();
        assert_eq!((support, length), (0.0, 0.0));
        let drift = "((a:0.1,b:0.25)0.902:0.3,c:0.4);\n";
        let (support, length) = newick_deviation(drift, tree).unwrap();
        assert!((support - 0.002).abs() < 1e-12 && (length - 0.05).abs() < 1e-12);
        for other in [
            "((a:0.1,d:0.2)0.900:0.3,c:0.4);\n",
            "((a:0.1,c:0.2)0.900:0.3,b:0.4);\n",
            "(a:0.1,(b:0.2,c:0.4)0.900:0.3);\n",
            "((a:0.1,b:0.2)0.900:0.3,c:0.4,d:0.5);\n",
            "((b:0.2,a:0.1)0.900:0.3,c:0.4);\n",
            "((a:0.1,b:0.2)0.900:0.3,c:0.4);",
            "((a:nan,b:0.2)0.900:0.3,c:0.4);\n",
            "((a:0.1,b:0.2):0.3,c:0.4);\n",
            "((a:0.1,b:0.2)0.900,c:0.4);\n",
        ] {
            assert!(newick_deviation(other, tree).is_err(), "{other}");
        }
    }

    /// `canonical_newick` orders each node's children by the smallest tip
    /// name under them, and keeps every name and number as it was written.
    #[test]
    fn test_canonical_newick_orders_the_children() {
        let canonical = "((a:0.1,b:0.2)0.900:0.3,(c:0.4,d:0.5)1.000:0.6);\n";
        for tree in [
            canonical,
            "((d:0.5,c:0.4)1.000:0.6,(b:0.2,a:0.1)0.900:0.3);\n",
            "((c:0.4,d:0.5)1.000:0.6,(a:0.1,b:0.2)0.900:0.3);",
        ] {
            assert_eq!(canonical_newick(tree), canonical, "{tree}");
        }
        let other = "((a:0.1,c:0.4)0.900:0.3,(b:0.2,d:0.5)1.000:0.6);\n";
        assert_ne!(canonical_newick(other), canonical);
    }
}
