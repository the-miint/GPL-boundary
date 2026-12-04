// The parity cases (src/module/parity.rs) replayed through the module: run
// by scripts/check-wasm.sh with GB_MODULE, GB_ABI_CASES (the cases the Rust
// tests write) and GB_ABI_REPLAY (where the replays go) set. Each case is
// replayed twice, on fresh instances; the Rust tests then check both
// (module::parity::tests::test_replayed_outputs_pass_their_checks).

import assert from 'node:assert/strict';
import { mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';
import { instantiate } from './module.mjs';

const cases = process.env.GB_ABI_CASES;
const replays = process.env.GB_ABI_REPLAY;
assert.ok(cases, 'GB_ABI_CASES: the directory the Rust tests write the parity cases to');
assert.ok(replays, 'GB_ABI_REPLAY: the directory to replay the parity cases to');

// The directory of each instance's file system that a case's paths are
// under: `{root}` in a request.
const ROOT = '/work';

// A fresh instance, holding a copy of the files `from` (an instance, or
// none) holds under ROOT, as a host copies an index into each instance that
// aligns against it.
async function fresh(from) {
  const gb = await instantiate();
  gb.module.FS.mkdirTree(ROOT);
  for (const name of from ? from.module.FS.readdir(ROOT) : []) {
    const path = `${ROOT}/${name}`;
    if (from.module.FS.isFile(from.module.FS.stat(path).mode)) {
      gb.module.FS.writeFile(path, from.module.FS.readFile(path));
    }
  }
  return gb;
}

// Replay the case in `dir` (steps.json, and the files and payloads it
// names) into `out`: replies.json, the batches' replies, with each batch's
// outputs in batch-<n>-<label>.arrows and each file read in file-<path>.
async function replay(dir, out) {
  const steps = JSON.parse(readFileSync(join(dir, 'steps.json'), 'utf8'));
  rmSync(out, { recursive: true, force: true });
  mkdirSync(out, { recursive: true });
  let gb = await fresh();
  const replies = [];
  for (const step of steps) {
    const [[kind, args]] = Object.entries(step);
    if (kind === 'instance') {
      gb = await fresh(gb);
    } else if (kind === 'write') {
      gb.module.FS.writeFile(`${ROOT}/${args.path}`, readFileSync(join(dir, args.file)));
    } else if (kind === 'batch') {
      const request = JSON.parse(JSON.stringify(args.request).replaceAll('{root}', ROOT));
      const reply = gb.call(request, new Uint8Array(readFileSync(join(dir, args.payload))));
      assert.equal(reply.success, true, `${dir}: ${reply.error}`);
      for (const output of reply.outputs) {
        writeFileSync(join(out, `batch-${replies.length}-${output.label}.arrows`), output.bytes);
        delete output.bytes;
      }
      replies.push(reply);
    } else if (kind === 'read') {
      writeFileSync(join(out, `file-${args.path}`), gb.module.FS.readFile(`${ROOT}/${args.path}`));
    } else {
      assert.fail(`${dir}: a step of kind ${kind}`);
    }
  }
  writeFileSync(join(out, 'replies.json'), JSON.stringify(replies));
}

const names = readdirSync(cases).sort();

test('the Rust tests wrote the parity cases', () => {
  assert.ok(names.length > 0, cases);
});

for (const name of names) {
  test(`parity case ${name}, replayed twice`, async () => {
    for (const run of ['1', '2']) {
      await replay(join(cases, name), join(replays, name, run));
    }
  });
}
