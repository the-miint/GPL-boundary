// The parity cases (src/module/parity.rs) replayed through the inline host:
// run by scripts/check-wasm.sh with GB_ABI_CASES (the cases the Rust unit
// tests write) and GB_ABI_REPLAY_HOST (where the replays go) set. Each case
// is replayed twice, each time on a new host; the unit tests then check
// both, as they check the replays through the module alone.

import assert from 'node:assert/strict';
import { readdirSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';
import { replay } from '../../test/replay.mjs';
import { allocator, host, served } from './fixtures.mjs';

const cases = process.env.GB_ABI_CASES;
const replays = process.env.GB_ABI_REPLAY_HOST;

// The directory a case's paths are under: `{root}` in a request. A tool
// writes only in a directory its instance has, and every instance has
// /tmp.
const ROOT = '/tmp';

// Replay the case in `dir` into `out` through the host's calls: a file
// written is put, a file read is taken out of the instance the last batch
// ran on, and a new instance gets the files read so far put (each batch's
// instance is the host's choice).
async function replayed(dir, out) {
  const { gb } = host();
  const read = new Map();
  let last;
  const put = (path, bytes) => {
    const reply = gb.putFile(path, bytes);
    assert.equal(reply.success, true, `${dir}: ${reply.error}`);
  };
  await replay(dir, out, ROOT, {
    instance: () => read.forEach((bytes, path) => put(path, bytes)),
    write: put,
    batch: (request, input) => {
      const { targets, allocate } = allocator();
      const reply = gb.batch(request.batch, input, allocate);
      last = { tool: request.batch.tool, config: request.batch.config };
      return { reply, outputs: targets };
    },
    read: (path) => {
      const { targets, allocate } = allocator();
      const taken = gb.takeFile(last, path, allocate);
      assert.equal(taken.success, true, `${dir}: ${taken.error}`);
      read.set(path, targets[0].bytes);
      return targets[0].bytes;
    },
  });
}

const names = served.skip || !cases ? [] : readdirSync(cases).sort();

test('the Rust tests wrote the parity cases', served, () => {
  assert.ok(cases, 'GB_ABI_CASES: the directory the Rust tests write the parity cases to');
  assert.ok(replays, 'GB_ABI_REPLAY_HOST: the directory to replay the parity cases to');
  assert.ok(names.length > 0, cases);
});

for (const name of names) {
  test(`parity case ${name}, replayed twice through the host`, async () => {
    for (const run of ['1', '2']) {
      await replayed(join(cases, name), join(replays, name, run));
    }
  });
}
