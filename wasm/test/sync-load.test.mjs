// Loading without waiting: run by scripts/check-wasm.sh with GB_MODULE set.
// A host called synchronously (from C, through EM_JS, in the Worker that
// runs DuckDB) cannot await the factory's promise, so the instance must be
// ready when the factory returns: the object passed to it is the instance.
// The load runs in a worker_threads Worker, as such a host does.

import assert from 'node:assert/strict';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { Worker } from 'node:worker_threads';

const loader = process.env.GB_MODULE;
assert.ok(loader, 'GB_MODULE: the module loader scripts/build-wasm.sh prints');

// In the Worker: load, then, in the same task, call the instance's exports
// and send init through gb_call. Posts what it saw once the factory's
// promise settles.
const WORKER = `
const { parentPort, workerData } = require('node:worker_threads');
const { readFileSync } = require('node:fs');
const createGplBoundary = require(workerData.loader);
const bytes = readFileSync(workerData.wasm);
const instance = {
  wasmBinary: bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength),
};
const ready = createGplBoundary(instance);
const seen = { exports: typeof instance._gb_abi_version };
if (seen.exports === 'function') {
  seen.abiVersion = instance._gb_abi_version();
  const request = new TextEncoder().encode(JSON.stringify({ init: {} }));
  const block = instance._gb_alloc(request.length) >>> 0;
  new Uint8Array(instance.wasmMemory.buffer).set(request, block);
  const reply = instance._gb_call(block, request.length, 0, 0) >>> 0;
  instance._gb_dealloc(block, request.length);
  const at = instance._gb_reply_json(reply) >>> 0;
  const length = instance._gb_reply_json_len(reply) >>> 0;
  const json = new Uint8Array(instance.wasmMemory.buffer).slice(at, at + length);
  instance._gb_reply_free(reply);
  seen.init = JSON.parse(new TextDecoder().decode(json));
}
ready.then(
  (module) => parentPort.postMessage({ ...seen, resolvedToIt: module === instance }),
  (error) => parentPort.postMessage({ ...seen, rejected: String(error) }),
);
`;

test('the factory leaves its argument a ready instance before it returns', async () => {
  const worker = new Worker(WORKER, {
    eval: true,
    workerData: { loader, wasm: join(dirname(loader), 'gpl_boundary.wasm') },
  });
  const seen = await new Promise((resolve, reject) => {
    worker.once('message', resolve);
    worker.once('error', reject);
  });
  await worker.terminate();
  assert.equal(seen.exports, 'function', 'the exports, when the factory returns');
  assert.equal(seen.abiVersion, 1);
  assert.equal(seen.init.success, true, seen.init.error);
  assert.equal(seen.init.abi_version, 1);
  assert.equal(seen.rejected, undefined);
  assert.equal(seen.resolvedToIt, true, 'the promise resolves to the same object');
});
