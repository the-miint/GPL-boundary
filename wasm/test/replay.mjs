// Replaying a parity case (src/module/parity.rs), the part every host's
// replay shares: reading its steps and writing what the Rust unit tests'
// check of the replays reads. A host's replay test supplies how it takes
// each step.

import assert from 'node:assert/strict';
import { mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

// Replay the case in `dir` (steps.json, and the files and payloads it
// names) into `out`: replies.json, the batches' replies, with each batch's
// outputs in batch-<n>-<label>.arrows and each file read in file-<path>.
// A case's paths are under `{root}`, which is `root` here. The steps are
// `host`'s:
//   instance()             the next batches run on a new instance
//   write(path, bytes)     a file the next batches read
//   batch(request, input)  {reply, outputs: [{label, bytes}]}
//   read(path)             the bytes of a file a batch wrote
// each of which may return a promise.
export async function replay(dir, out, root, host) {
  const steps = JSON.parse(readFileSync(join(dir, 'steps.json'), 'utf8'));
  rmSync(out, { recursive: true, force: true });
  mkdirSync(out, { recursive: true });
  const replies = [];
  for (const step of steps) {
    const [[kind, args]] = Object.entries(step);
    if (kind === 'instance') {
      await host.instance();
    } else if (kind === 'write') {
      await host.write(`${root}/${args.path}`, new Uint8Array(readFileSync(join(dir, args.file))));
    } else if (kind === 'batch') {
      const request = JSON.parse(JSON.stringify(args.request).replaceAll('{root}', root));
      const input = new Uint8Array(readFileSync(join(dir, args.payload)));
      const { reply, outputs } = await host.batch(request, input);
      assert.equal(reply.success, true, `${dir}: ${reply.error}`);
      for (const { label, bytes } of outputs) {
        writeFileSync(join(out, `batch-${replies.length}-${label}.arrows`), bytes);
      }
      replies.push(reply);
    } else if (kind === 'read') {
      writeFileSync(join(out, `file-${args.path}`), await host.read(`${root}/${args.path}`));
    } else {
      assert.fail(`${dir}: a step of kind ${kind}`);
    }
  }
  writeFileSync(join(out, 'replies.json'), JSON.stringify(replies));
}
