// The module through its exports, as a host calls it: run by
// scripts/check-wasm.sh with GB_MODULE set (see module.mjs).

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { EXPORTS, instantiate } from './module.mjs';

const cargoToml = readFileSync(new URL('../../Cargo.toml', import.meta.url), 'utf8');
const VERSION = /^version = "(.*)"$/m.exec(cargoToml)[1];
// The ABI this host speaks: a host checks the module's against its own.
const ABI_VERSION = 2;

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
  // Memory's maximum is 2 GiB, part of it in use already.
  assert.equal(gb.module._gb_alloc(0x7fffffc0), 0);
  // A failed allocation leaves the instance working.
  assert.equal(gb.call({ init: {} }).success, true);
});

test('a payload on a request that takes none is refused, and the instance answers on', async () => {
  const gb = await instantiate();
  const requests = {
    init: {},
    describe: { tool: 'no-such' },
    fingerprint: { tool: 'no-such' },
    close: {},
  };
  for (const [kind, args] of Object.entries(requests)) {
    assert.deepEqual(gb.call({ [kind]: args }, new Uint8Array(5)), {
      success: false,
      error: `${kind} takes no payload (got 5 bytes)`,
    });
  }
  assert.equal(gb.call({ init: {} }).success, true);
});

test('fingerprint is [tool, config] as JSON, the keys sorted, with the threads a run starts', async () => {
  const gb = await instantiate();
  const reply = gb.call({ fingerprint: { tool: 't', config: { b: 1, a: { d: 2, c: [3, 1] } } } });
  assert.deepEqual(reply, { success: true, fingerprint: '["t",{"a":{"c":[3,1],"d":2},"b":1}]', threads: 0 });
  assert.equal(gb.call({ fingerprint: { tool: 't' } }).fingerprint, '["t",null]');
});

test('close answers on an instance that serves nothing', async () => {
  assert.deepEqual((await instantiate()).call({ close: {} }), { success: true });
});

test('a batch of an unknown tool is refused under its batch_id', async () => {
  const gb = await instantiate();
  const reply = gb.call({ batch: { tool: 'no-such', batch_id: 9 } }, new Uint8Array(16));
  assert.deepEqual(reply, { success: false, error: 'Unknown tool: no-such', batch_id: 9 });
});

test('requests the module cannot read are refused, saying why', async () => {
  const gb = await instantiate();
  const requests = [
    { nope: {} },
    { init: { x: 1 } },
    { batch: { config: {} } },
    { batch: { tool: 't', shm_input: '/x' } },
    { init: {}, close: {} },
    [],
    'init',
  ];
  for (const request of requests) {
    const reply = gb.call(request);
    assert.deepEqual(Object.keys(reply).sort(), ['error', 'success'], JSON.stringify(request));
    assert.equal(reply.success, false);
    assert.match(reply.error, /^request: /);
  }
  assert.equal(gb.call({ init: {} }).success, true);
});

test('each instance has its own memory and file system', async () => {
  const [a, b] = [await instantiate(), await instantiate()];
  assert.notEqual(a.module.wasmMemory, b.module.wasmMemory);
  a.module.FS.writeFile('/only-in-a', 'a');
  assert.equal(a.module.FS.analyzePath('/only-in-a').exists, true);
  assert.equal(b.module.FS.analyzePath('/only-in-a').exists, false);
  assert.equal(a.call({ init: {} }).success, true);
  assert.equal(b.call({ init: {} }).success, true);
});

// The offsets of a WebAssembly binary's active data segments: those of its
// data section (id 11) with flags 0 or 2, each placed by an `i32.const`.
function activeDataOffsets(bytes) {
  let at = 8; // past the magic number and the version
  const leb = (signed) => {
    let [value, shift, byte] = [0, 0, 0x80];
    while (byte & 0x80) {
      byte = bytes[at++];
      value |= (byte & 0x7f) << shift;
      shift += 7;
    }
    return signed && shift < 32 && byte & 0x40 ? value | (-1 << shift) : value >>> 0;
  };
  while (at < bytes.length) {
    const id = bytes[at++];
    const end = leb() + at;
    if (id === 11) {
      const offsets = [];
      for (let count = leb(); count > 0; count--) {
        const flags = leb();
        if (flags !== 1) {
          if (flags === 2) leb(); // the memory's index
          assert.equal(bytes[at++], 0x41, 'a data offset that is not an i32.const');
          offsets.push(leb(true));
          assert.equal(bytes[at++], 0x0b);
        }
        const length = leb();
        at += length;
      }
      return offsets;
    }
    at = end;
  }
  return [];
}

// The stack is the first 8 MiB of memory (build.rs: STACK_SIZE and
// --stack-first), below static data, so an overflow traps rather than
// overwrite data.
test('static data sits above the stack', {
  skip: process.env.GB_VARIANT?.endsWith('-threads') &&
    'the threads module places its data at run time (passive segments)',
}, () => {
  const wasm = readFileSync(join(dirname(process.env.GB_MODULE), 'gpl_boundary.wasm'));
  const offsets = activeDataOffsets(wasm);
  assert.ok(offsets.length > 0, 'no active data segments');
  assert.ok(Math.min(...offsets) >= 8 * 1024 * 1024, `data at ${Math.min(...offsets)}`);
});
