// The parity cases (src/module/parity.rs) replayed through the Worker host,
// under node: run by scripts/check-wasm.sh with GB_ABI_CASES (the cases the
// Rust unit tests write), GB_ABI_REPLAY_WORKER (where the replays go),
// GB_MODULE, GB_VARIANT and GB_THREADS set. Each case is replayed twice, each
// time on a new host serving the variant's module: by the js producer, then
// by the c producer where the variant has one (the module with threads),
// else by the js one again. The unit tests then check both, as they check
// the replays through the module alone.

import assert from 'node:assert/strict';
import { readdirSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { replay } from '../../test/replay.mjs';
import { session } from './test/hosts.mjs';
import { assetPath, bytes } from './test/workers.mjs';

const cases = process.env.GB_ABI_CASES;
const replays = process.env.GB_ABI_REPLAY_WORKER;
const variant = process.env.GB_VARIANT;
const threads = process.env.GB_THREADS ? variant : null;
const module = process.env.GB_MODULE;
const skip = !(cases && replays && variant && module) && 'scripts/check-wasm.sh sets GB_ABI_CASES, GB_ABI_REPLAY_WORKER, GB_MODULE and GB_VARIANT';
// The test helpers find the build's files under GB_DIST, the directory of
// every variant's (in this test's process only: GB_DIST also selects the
// inline host's tests of every family).
if (module) {
  process.env.GB_DIST = dirname(dirname(module));
}

// How long a case's two replays may take: a hang fails the test rather than
// the run.
const TIMEOUT_MS = 300_000;

// The directory a case's paths are under: `{root}` in a request. A tool
// writes only in a directory its instance has, and every instance has
// /tmp.
const ROOT = '/tmp';

// The job's result, which must have ended done and succeeded.
function succeeded(ended, what) {
  assert.equal(ended.outcome, 'done', `${what}: ${JSON.stringify(ended)}`);
  assert.equal(ended.reply.success, true, `${what}: ${ended.reply.error}`);
  return ended;
}

// Replay the case in `dir` into `out` through a Worker host driven by
// `producer`: a file written is put, a file read is taken from the Worker
// the last batch ran on, and a new instance gets the files read so far put
// (each batch's Worker is the host's: its key's).
async function replayed(dir, out, producer) {
  const family = variant.replace(/-threads$/, '');
  const entries = {
    [family]: { loader: assetPath(`${variant}/gpl-boundary.js`), wasm: await bytes(`${variant}/gpl_boundary.wasm`) },
  };
  const host = await session({ producer, threads }, [], { entries });
  try {
    const one = async (job, what) => {
      const [[ended]] = await host.steps([{ jobs: [job] }]);
      return succeeded(ended, `${dir}: ${what}`);
    };
    const put = (path, data) => one({ request: { put_file: { path } }, payload: data.slice().buffer }, `put ${path}`);
    const read = new Map();
    let last;
    await replay(dir, out, ROOT, {
      instance: async () => {
        for (const [path, data] of read) {
          await put(path, data);
        }
      },
      write: put,
      batch: async ({ batch }, input) => {
        last = { tool: batch.tool, config: batch.config };
        const { reply, outputs } = await one({ request: { batch }, payload: input.slice().buffer }, `batch ${batch.batch_id}`);
        return {
          reply,
          outputs: (reply.outputs ?? []).map(({ label }, i) => ({ label, bytes: new Uint8Array(outputs[i]) })),
        };
      },
      read: async (path) => {
        const { outputs } = await one({ request: { take_file: { ...last, path } } }, `take ${path}`);
        const data = new Uint8Array(outputs[0]);
        read.set(path, data);
        return data;
      },
    });
  } finally {
    await host.close();
  }
}

const names = skip ? [] : readdirSync(cases).sort();

test('the Rust tests wrote the parity cases', { skip }, () => {
  assert.ok(names.length > 0, cases);
});

for (const name of names) {
  const producers = ['js', threads ? 'c' : 'js'];
  test(`parity case ${name}, replayed through the Worker host by the ${producers.join(' and ')} producers`, { timeout: TIMEOUT_MS }, async () => {
    for (const [i, producer] of producers.entries()) {
      await replayed(join(cases, name), join(replays, name, String(i + 1)), producer);
    }
  });
}
