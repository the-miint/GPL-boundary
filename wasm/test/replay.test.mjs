// The parity cases (src/module/parity.rs) replayed through the module: run
// by scripts/check-wasm.sh with GB_MODULE, GB_ABI_CASES (the cases the Rust
// unit tests write) and GB_ABI_REPLAY (where the replays go) set. Each case
// is replayed twice, on fresh instances; the unit tests then check both.

import assert from 'node:assert/strict';
import { readdirSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';
import { instantiate } from './module.mjs';
import { replay } from './replay.mjs';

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

// Replay the case in `dir` into `out` through the module's exports, on the
// instance's file system.
async function replayed(dir, out) {
  let gb = await fresh();
  await replay(dir, out, ROOT, {
    instance: async () => {
      gb = await fresh(gb);
    },
    write: (path, bytes) => gb.module.FS.writeFile(path, bytes),
    batch: (request, input) => {
      const reply = gb.call(request, input);
      const outputs = (reply.outputs ?? []).map((output) => {
        const { bytes } = output;
        delete output.bytes;
        return { label: output.label, bytes };
      });
      return { reply, outputs };
    },
    read: (path) => gb.module.FS.readFile(path),
  });
}

const names = readdirSync(cases).sort();

test('the Rust tests wrote the parity cases', () => {
  assert.ok(names.length > 0, cases);
});

for (const name of names) {
  test(`parity case ${name}, replayed twice`, async () => {
    for (const run of ['1', '2']) {
      await replayed(join(cases, name), join(replays, name, run));
    }
  });
}
