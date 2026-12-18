# The daemon's protocol

How miint talks to the native daemon: the NDJSON session on stdin and stdout
("Protocol"), the introspection flags and the version fields ("CLI
introspection"), and the Arrow IPC streams in shared memory ("Arrow IPC write
strategy"). Who creates and who unlinks a segment is in `CLAUDE.md`, "Shared
memory lifecycle"; each tool's schemas and knobs in `docs/TOOLS.md`; the
WebAssembly module's ABI in `wasm/ABI.md`.

## Protocol

Daemon-only NDJSON over stdin/stdout. Every invocation is a session.
There is no single-shot mode.

```
1. {"init": {...}}                         ← required first line
   ←  {"success": true, "protocol_version": 3,
        "tools": [{"name": "bowtie2-align", "schema_version": 2}, ...]}
2. {"tool":"...","config":{...},"shm_input":"...","shm_input_size":S,"batch_id":N}   (≥0 times)
   ←  {"success": true, "schema_version": K, "batch_id": N,
        "shm_outputs": [...], "result": {...}}
3. {"shutdown": true}  OR  EOF  OR  idle_timeout_ms expires       ← exit 0
```

**Init message** (first line, required):
```json
{"init": {
  "idle_timeout_ms": 60000,
  "max_workers": 4,
  "workers_per_fingerprint": 1,
  "max_idle_workers": 4,
  "worker_idle_ms": 300000
}}
```
- `idle_timeout_ms` — auto-exit after this much stdin silence. Default
  60_000. Set to `0` to disable.
- `max_workers` — soft cap on resident subprocess workers (only
  bowtie2-align uses subprocesses today). Default 4.
- `workers_per_fingerprint` — per-fingerprint subprocess cap. Default
  1; bowtie2's process-wide global mutex makes >1 useless.
- `max_idle_workers` — idle subprocess workers retained after a burst.
  Default 4.
- `worker_idle_ms` — per-worker idle deadline. The sweeper evicts a
  worker when its `last_used + worker_idle_ms < now` AND it has no
  in-flight batch. Default 300_000.

**Init reply** carries the wire-protocol version and a tool-registry
advertisement:
```json
{"success": true,
 "protocol_version": 3,
 "tools": [
   {"name": "bowtie2-align",  "schema_version": 2},
   {"name": "bowtie2-build",  "schema_version": 1},
   {"name": "fasttree",       "schema_version": 2},
   {"name": "prodigal",       "schema_version": 2},
   {"name": "prodigal-train", "schema_version": 1}
 ]}
```
- `protocol_version` is incremented on any breaking change to the wire
  envelope (init/batch/shutdown shape, response field set). Separate from
  per-tool `schema_version`. Current: 3.
- `tools` (added in protocol v3) is the daemon's tool registry. Lets
  miint do capability detection ("is bowtie2-align available?") and
  per-tool schema-version drift checks at handshake time without a
  trial batch submission. Entries are sorted by name for deterministic
  output. Older clients ignore the unknown field; the addition is
  strictly additive.

**Batch request** (one per line, any number):
```json
{"tool": "fasttree",
 "config": {"seq_type": "nucleotide", "seed": 12345},
 "shm_input": "/miint-input-uuid",
 "shm_input_size": 8192,
 "batch_id": 42}
```
- `shm_input_size` is REQUIRED. Exact byte count of the Arrow IPC stream
  in `shm_input`. The reader maps exactly this many bytes; `fstat` does not
  size the mapping (Darwin POSIX shm has unreliable `fstat` semantics) and
  only refuses a size past the segment's end. miint, which created the
  input segment, already knows this value. A size of 0 (an empty segment)
  is an input with no batches; any other stream must end with its
  end-of-stream marker, and one without it is refused.
- `batch_id` is optional but recommended. Echoed verbatim on the matching
  response so out-of-order completions across distinct fingerprints can be
  correlated.
- **Multi-fingerprint dispatch:** every batch carries its own
  `(tool, config)` and is routed independently. Distinct fingerprints
  may complete out of order; correlate responses via `batch_id`.
- `metrics` (optional bool, default `false`) — opt-in per-batch worker
  telemetry. When `true` on a `bowtie2-align` batch, the response carries a
  `metrics` object (see below). Non-opted batches pay nothing. Ignored by
  in-process tools.

**Batch response**:
```json
{"success": true,
 "schema_version": 2,
 "batch_id": 42,
 "shm_outputs": [{"name": "/gb-1234-0-tree", "label": "tree", "size": 8192}],
 "result": {"n_nodes": 7, "n_leaves": 4, "root": 6}}
```
- `schema_version` — per-tool (FastTree=2, Prodigal=2, Bowtie2=2,
  Bowtie2-build=1, Prodigal-train=1 as of writing); bumped on breaking
  output-schema changes.
- `shm_outputs` — omitted when empty. Labels match `[a-z0-9-]+`.
- `result` — lightweight metadata; bulk data always travels in
  `shm_outputs`.
- `metrics` — present only when the request set `metrics: true` AND the
  batch ran in a subprocess worker (bowtie2-align). Omitted otherwise. See
  below.

**Per-batch worker telemetry (`metrics`)** — opt-in, diagnostic-only,
purely additive (no `protocol_version` bump; older clients ignore it).
Populated **only for subprocess workers** (bowtie2-align): `getrusage`
aggregates a whole process, which is exactly one batch's work in a
single-purpose worker but would mix concurrent batches in the shared daemon,
so in-process tools never emit it. Counter fields are per-batch deltas
(after − before, bracketing the tool call); `worker_rss_kb` is an absolute
peak. Example:
```json
{"success": true, "schema_version": 2, "batch_id": 42,
 "shm_outputs": [...], "result": {...},
 "metrics": {
   "worker_wall_ms": 55230, "worker_user_ms": 4100, "worker_sys_ms": 900,
   "worker_majflt": 51234, "worker_minflt": 120000,
   "worker_inblock": 812000, "worker_oublock": 0,
   "worker_nvcsw": 4096, "worker_nivcsw": 12,
   "worker_rss_kb": 410000, "worker_rss_current_kb": 398000,
   "worker_read_bytes": 415662080, "worker_write_bytes": 0,
   "worker_reused": false, "t_dispatch_ms": 3, "t_worker_ms": 55180}}
```
- `worker_majflt` (`ru_majflt` delta) is the headline metric: major page
  faults that hit disk = the scattered cold random-index reads. Decides
  compute-vs-cold-I/O without inference.
- `worker_user_ms`/`worker_sys_ms` (`ru_utime`/`ru_stime` deltas): CPU time.
  `wall ≫ user+sys` ⇒ I/O-stalled; `wall ≈ user+sys` ⇒ CPU-bound.
- `worker_minflt`, `worker_inblock`/`worker_oublock` (512B blocks),
  `worker_nvcsw` (voluntary ctx switches — a blocking-I/O signal),
  `worker_nivcsw` (involuntary — CPU contention).
- `worker_rss_kb` peak RSS (`ru_maxrss`, absolute); `worker_rss_current_kb`
  current RSS.
- `worker_reused` — `false` on the first batch after a worker spawns (cold
  index), `true` once warm. An evict+respawn resets it to cold.
- `t_dispatch_ms` daemon queue/dispatch latency (receive → worker stdin);
  `t_worker_ms` daemon-observed worker portion (stdin write → response read,
  brackets `worker_wall_ms` plus IPC/marshaling).
- **Platform**: `worker_inblock`/`worker_oublock` are 0 on macOS (Darwin
  does not track them); `worker_rss_current_kb`/`worker_read_bytes`/
  `worker_write_bytes` are `/proc`-derived and omitted (Linux only). The
  production target is Linux/Lustre.

**Shutdown** (graceful):
```json
{"shutdown": true}
```
Or close stdin (EOF), or wait `idle_timeout_ms`. All three result in a
clean exit code 0; in-flight batches complete before exit.

## CLI introspection

The binary supports introspection flags (no stdin required):

- `gpl-boundary --version` -- JSON with gpl-boundary version + all tool versions
- `gpl-boundary --list-tools` -- JSON array of available tool names
- `gpl-boundary --describe fasttree` -- JSON with config params, the input
  Arrow schema, each output's label and Arrow schema (`outputs`), response
  metadata fields

These let miint programmatically discover capabilities without hardcoding.

### Tool config introspection — three independent versions

`--describe <tool>` returns three integer version fields. They have
distinct bump policies and are NOT substitutes for each other:

- `schema_version` — output Arrow schema only. Bumped when a column
  is added/renamed/removed, a column type changes, or null-translation
  semantics shift. A caller decoding a batch response checks this to
  fail fast on a schema mismatch.
- `describe_version` — `--describe` introspection surface. Bumped on
  any change to `config_params` (add/rename/remove, type/default/
  allowed-values edit) or `response_metadata` (documentation-only,
  does not affect Arrow). `input_schema` / `outputs` edits also
  bump this, but those always co-bump `schema_version`. A caller
  doing capability detection ("does this tool advertise knob X?")
  checks this.
- `protocol_version` — wire envelope (init/batch/shutdown shape).
  Lives on the init reply, not in `--describe`. Bumped on any
  breaking change to the JSON envelope. A caller speaking the wire
  protocol checks this.

Current landmark values (see `src/tools/mod.rs::tests::test_describe_version_landmarks`):
fasttree=4, bowtie2-align=6, prodigal=5, bowtie2-build/prodigal-train=2.
fasttree's history is documented in a CHANGELOG block above its
`describe()` method.

## Arrow IPC write strategy

**Output (`write_batch_to_output_shm`)**: written in place through `arrow_ipc::ShmWriter`,
which `shm_open`s a fresh segment, sparsely reserves `GPL_BOUNDARY_MAX_SHM_BYTES`
virtual bytes (default 1 GiB) via a single `ftruncate`, and `mmap`s once. The
Arrow `StreamWriter` writes directly into the mapping. On `finish()` the
writer `munmap`s and closes. There is no copy of the whole stream (Arrow's
encoder builds each message in a buffer of its own, then writes it into the
mapping) and no remap during writing. POSIX shm objects are sparse on Linux and macOS, so the 1 GiB
reservation is virtually free for normal-sized outputs. If a tool produces an
output larger than the cap, `Write::write` returns `WriteZero` and the
writer's `Drop` unlinks the partial segment.

**The segment's reported file size stays at the reservation, not at the data
length.** The exact byte count travels in `ShmOutput::size` (i.e. in the JSON
response). The reader **must** use that value to size its mapping — `fstat`
returns the reservation, not the data. This is required because Darwin's
POSIX shm only allows `ftruncate` to set the size **once**; a second call
(to shrink at finish) returns EINVAL on macOS. The protocol's `size` field
is therefore the canonical, cross-platform source of truth — not a
side-channel through `fstat`.

**Reading (`map_shm(name, size)`, then `decode_stream(buffer)`)** — the
front end's read of an input segment; tests read output segments the same
way (`test_util::shm::read_batches_from_shm`). Caller supplies the data length
out-of-band: `BatchRequest::shm_input_size` for input segments,
`ShmOutput::size` for output segments. `fstat` does not size the mapping —
Darwin POSIX shm has unreliable `fstat` semantics, and gpl-boundary's own
outputs are over-allocated to a sparse-mmap reservation, so neither input
nor output segments can rely on `fstat` for cross-platform correctness. The
protocol's explicit byte counts are the canonical source of truth. `fstat`
is only a sanity gate: a `size` past the segment's end (which would map,
then SIGBUS on access) or a `size` of 0 against a non-empty segment is
refused.

Zero-copy via Arrow's `Buffer::from_custom_allocation`: `map_shm` wraps the
`ReadOnlyShm` mmap as a `Buffer` whose Arc-counted `Allocation` owner is the
mapping itself. `decode_stream` (shm-free, for any `Buffer`) uses Arrow's
`StreamDecoder::with_require_alignment(true)`, which slices that buffer for
each batch body without copying and refuses a misaligned body rather than
copying it; it also refuses a stream without its EOS marker. The tool gets
`RecordBatch`es that reference the mmap directly; the mapping survives until
the last batch (and any column derived from it) is dropped, even after
`shm_unlink`. Verified by `arrow_ipc::tests::test_input_mmap_outlives_unlink`,
`test_input_values_buffer_points_into_mmap` and
`frontend::tests::test_the_tool_reads_the_input_segment_in_place`.
