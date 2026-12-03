// The module through its exports, as a host calls it: run by
// scripts/check-wasm.sh with GB_MODULE set (see module.mjs).

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { EXPORTS, instantiate } from './module.mjs';

const cargoToml = readFileSync(new URL('../../Cargo.toml', import.meta.url), 'utf8');
const VERSION = /^version = "(.*)"$/m.exec(cargoToml)[1];
const ABI_VERSION = 1;

test('the module has its exports, its memory and its file system, and no main', async () => {
  const gb = await instantiate();
  for (const name of EXPORTS) {
    assert.equal(typeof gb.module[name], 'function', name);
  }
  assert.ok(gb.module.wasmMemory instanceof WebAssembly.Memory);
  assert.equal(typeof gb.module.FS.writeFile, 'function');
  assert.equal(gb.module._main, undefined);
  assert.equal(gb.module._gb_abi_version(), ABI_VERSION);
});

test('init reports the ABI, the version and the tools', async () => {
  const reply = (await instantiate()).call({ init: {} });
  assert.deepEqual(Object.keys(reply).sort(), [
    'abi_version',
    'gpl_boundary_version',
    'success',
    'tools',
  ]);
  assert.equal(reply.success, true);
  assert.equal(reply.abi_version, ABI_VERSION);
  assert.equal(reply.gpl_boundary_version, VERSION);
  // The tools register themselves as the module starts.
  assert.ok(reply.tools.length > 0);
  const names = reply.tools.map((tool) => tool.name);
  assert.deepEqual(names, [...names].sort());
  for (const tool of reply.tools) {
    assert.deepEqual(Object.keys(tool).sort(), ['name', 'schema_version']);
    assert.ok(Number.isInteger(tool.schema_version), tool.name);
  }
});

test('describe answers for each tool, and refuses an unknown one', async () => {
  const gb = await instantiate();
  for (const tool of gb.call({ init: {} }).tools) {
    const reply = gb.call({ describe: { tool: tool.name } });
    assert.equal(reply.success, true, tool.name);
    assert.equal(reply.description.name, tool.name);
    assert.equal(reply.description.schema_version, tool.schema_version);
    assert.ok(reply.description.config_params.length > 0, tool.name);
  }
  assert.deepEqual(gb.call({ describe: { tool: 'no-such' } }), {
    success: false,
    error: 'Unknown tool: no-such',
  });
});

test('gb_alloc gives aligned blocks, and null for none or for more than memory holds', async () => {
  const gb = await instantiate();
  for (const length of [1, 63, 64, 65, 4096, 1 << 20]) {
    const block = gb.module._gb_alloc(length) >>> 0;
    assert.notEqual(block, 0, `${length} bytes`);
    assert.equal(block % 64, 0, `${length} bytes at ${block}`);
    gb.module._gb_dealloc(block, length);
  }
  assert.equal(gb.module._gb_alloc(0), 0);
  // Memory's maximum is 2 GB, part of it in use already.
  assert.equal(gb.module._gb_alloc(0x7fffffc0), 0);
  // A failed allocation leaves the instance working.
  assert.equal(gb.call({ init: {} }).success, true);
});

test('a payload on a request that takes none is refused, and the instance answers on', async () => {
  const gb = await instantiate();
  assert.deepEqual(gb.call({ init: {} }, new Uint8Array(5)), {
    success: false,
    error: 'init takes no payload (got 5 bytes)',
  });
  assert.equal(gb.call({ init: {} }).success, true);
});

test('each instance has its own memory', async () => {
  const [a, b] = [await instantiate(), await instantiate()];
  assert.notEqual(a.module.wasmMemory, b.module.wasmMemory);
  assert.equal(a.call({ init: {} }).success, true);
  assert.equal(b.call({ init: {} }).success, true);
});
