// The parity cases (src/module/parity.rs) replayed through the Worker host,
// under node and in Chrome: run by scripts/check-wasm.sh with GB_ABI_CASES
// (the cases the Rust unit tests write), GB_ABI_REPLAY_WORKER (where the
// replays go: node/ and chrome/ under it), GB_MODULE, GB_VARIANT, GB_THREADS
// and CHROME set. Each case is replayed twice in each, each time on a new
// host serving the variant's module: by the js producer, then by the c
// producer where the variant has one (the module with threads), else by the
// js one again. In Chrome the host runs in a page served cross-origin
// isolated (test/both.mjs), which this test drives over the DevTools
// protocol (test/remote.mjs). The unit tests then check every replay, as
// they check the replays through the module alone.

import assert from 'node:assert/strict';
import { readdirSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { replay } from '../../test/replay.mjs';
import { inChrome } from './test/both.mjs';
import * as remote from './test/remote.mjs';

const cases = process.env.GB_ABI_CASES;
const replays = process.env.GB_ABI_REPLAY_WORKER;
const variant = process.env.GB_VARIANT;
const threads = process.env.GB_THREADS ? variant : null;
const module = process.env.GB_MODULE;
const skip = !(cases && replays && variant && module) && 'scripts/check-wasm.sh sets GB_ABI_CASES, GB_ABI_REPLAY_WORKER, GB_MODULE and GB_VARIANT';
// The directory of every variant's build. The test helpers find its files
// under GB_DIST in node (set in this test's process only: GB_DIST also
// selects the inline host's tests of every family), and under /dist/ in
// Chrome.
const dist = module && dirname(dirname(module));
if (module) {
  process.env.GB_DIST = dist;
}
// Where the page serves the module that drives a host.
const REMOTE = '/wasm/host/worker/test/remote.mjs';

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

const toBase64 = (data) => Buffer.from(data.buffer, data.byteOffset, data.byteLength).toString('base64');
const fromBase64 = (text) => Uint8Array.from(Buffer.from(text, 'base64'));

// Replay the case in `dir` into `out` through a Worker host driven by
// `producer`, opened, posted jobs and closed by `host` (test/remote.mjs's
// open, job and close, in this process or in a page): a file written is put,
// a file read is taken from the Worker the last batch ran on, and a new
// instance gets the files read so far put (each batch's Worker is the
// host's: its key's).
async function replayed(dir, out, producer, host) {
  await host.open({ producer, threads, variant });
  try {
    const one = async (request, data, what) =>
      succeeded(await host.job(request, data === null ? null : toBase64(data)), `${dir}: ${what}`);
    const put = (path, data) => one({ put_file: { path } }, data, `put ${path}`);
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
        const { reply, outputs } = await one({ batch }, input, `batch ${batch.batch_id}`);
        return {
          reply,
          outputs: (reply.outputs ?? []).map(({ label }, i) => ({ label, bytes: fromBase64(outputs[i]) })),
        };
      },
      read: async (path) => {
        const { outputs } = await one({ take_file: { ...last, path } }, null, `take ${path}`);
        const data = fromBase64(outputs[0]);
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

const producers = ['js', threads ? 'c' : 'js'];
const title = (name) => `parity case ${name}, replayed through the Worker host by the ${producers.join(' and ')} producers`;

// Each case's replays into `where` under the replays' directory.
async function replayInto(name, where, host) {
  for (const [i, producer] of producers.entries()) {
    await replayed(join(cases, name), join(replays, where, name, String(i + 1)), producer, host);
  }
}

for (const name of names) {
  test(`node: ${title(name)}`, { timeout: TIMEOUT_MS }, () => replayInto(name, 'node', remote));
}

if (!skip) {
  inChrome(
    (chrome) => {
      for (const name of names) {
        test(title(name), { timeout: TIMEOUT_MS }, async () => {
          const page = await chrome.open();
          try {
            const call = (fn) => (...args) => chrome.call(page, REMOTE, fn, ...args);
            await replayInto(name, 'chrome', { open: call('open'), job: call('job'), close: call('close') });
            assert.deepEqual(page.errors, [], 'no uncaught exception in the page or a Worker');
          } finally {
            await page.close();
          }
        });
      }
    },
    { dist },
  );
}
