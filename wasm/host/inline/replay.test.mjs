// The parity cases (src/module/parity.rs) replayed through the inline host:
// run by scripts/check-wasm.sh with GB_ABI_CASES (the cases the Rust tests
// write) and GB_ABI_REPLAY_HOST (where the replays go) set. Each case is
// replayed twice, each time on a new host; the Rust tests then check both
// (module::parity::tests::test_replayed_outputs_pass_their_checks), as they
// check the replays through the module alone (wasm/test/replay.test.mjs).

import assert from 'node:assert/strict';
import { mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';
import { allocator, host, served } from './fixtures.mjs';

const cases = process.env.GB_ABI_CASES;
const replays = process.env.GB_ABI_REPLAY_HOST;

// The directory a case's paths are under: `{root}` in a request. A tool
// writes only in a directory its instance has, and every instance has
// /tmp.
const ROOT = '/tmp';

// Replay the case in `dir` (steps.json, and the files and payloads it
// names) into `out`, as wasm/test/replay.test.mjs does, through the host's
// calls: a file written is put, a file read is taken out of the instance
// the last batch ran on, and a fresh instance gets the files read so far
// put (each batch's instance is the host's choice).
function replay(dir, out) {
  const steps = JSON.parse(readFileSync(join(dir, 'steps.json'), 'utf8'));
  rmSync(out, { recursive: true, force: true });
  mkdirSync(out, { recursive: true });
  const { gb } = host();
  const replies = [];
  const read = new Map();
  let last;
  for (const step of steps) {
    const [[kind, args]] = Object.entries(step);
    if (kind === 'instance') {
      for (const [path, bytes] of read) {
        const put = gb.putFile(path, bytes);
        assert.equal(put.success, true, `${dir}: ${put.error}`);
      }
    } else if (kind === 'write') {
      const put = gb.putFile(`${ROOT}/${args.path}`, new Uint8Array(readFileSync(join(dir, args.file))));
      assert.equal(put.success, true, `${dir}: ${put.error}`);
    } else if (kind === 'batch') {
      const request = JSON.parse(JSON.stringify(args.request).replaceAll('{root}', ROOT));
      const { targets, allocate } = allocator();
      const reply = gb.batch(request.batch, new Uint8Array(readFileSync(join(dir, args.payload))), allocate);
      assert.equal(reply.success, true, `${dir}: ${reply.error}`);
      for (const { label, bytes } of targets) {
        writeFileSync(join(out, `batch-${replies.length}-${label}.arrows`), bytes);
      }
      replies.push(reply);
      last = { tool: request.batch.tool, config: request.batch.config };
    } else if (kind === 'read') {
      const path = `${ROOT}/${args.path}`;
      const { targets, allocate } = allocator();
      const taken = gb.takeFile(last, path, allocate);
      assert.equal(taken.success, true, `${dir}: ${taken.error}`);
      read.set(path, targets[0].bytes);
      writeFileSync(join(out, `file-${args.path}`), targets[0].bytes);
    } else {
      assert.fail(`${dir}: a step of kind ${kind}`);
    }
  }
  writeFileSync(join(out, 'replies.json'), JSON.stringify(replies));
}

const names = served.skip || !cases ? [] : readdirSync(cases).sort();

test('the Rust tests wrote the parity cases', served, () => {
  assert.ok(cases, 'GB_ABI_CASES: the directory the Rust tests write the parity cases to');
  assert.ok(replays, 'GB_ABI_REPLAY_HOST: the directory to replay the parity cases to');
  assert.ok(names.length > 0, cases);
});

for (const name of names) {
  test(`parity case ${name}, replayed twice through the host`, () => {
    for (const run of ['1', '2']) {
      replay(join(cases, name), join(replays, name, run));
    }
  });
}
