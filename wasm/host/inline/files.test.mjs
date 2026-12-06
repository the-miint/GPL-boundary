// The inline host's files: put into every instance, read-only, and taken
// out of the instance a tool wrote them in. See fixtures.mjs.

import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  NONE_HELD,
  allocator,
  batch,
  copiesDuring,
  fail,
  family,
  held,
  host,
  payload,
  served,
  variant,
} from './fixtures.mjs';

const withFiles = { skip: served.skip || (!family.files && `no ${variant} tool reads another's file`) };

// emscripten's errno for a file opened against its mode (WASI's EACCES).
const EACCES = 2;

// `length` bytes as a caller's view of them: in a larger buffer.
function bytes(length) {
  const heap = new Uint8Array(length + 64);
  const view = heap.subarray(32, 32 + length);
  view.forEach((_, i) => (view[i] = i % 251));
  return view;
}

test('a tool\'s file, taken out and put back, is read by another tool, also on an instance made after an eviction', withFiles, () => {
  const { gb, modules } = host({ maxInstances: 1 });
  const { make, wrote, put, use } = family.files;
  const [makeRequest, makeInput] = make;
  const made = gb.batch({ ...makeRequest, batch_id: 1 }, payload(makeInput), allocator().allocate);
  assert.equal(made.success, true, made.error);
  const [maker] = modules;
  const paths = wrote(made);
  assert.ok(paths.length > 0);
  for (const path of paths) {
    const { targets, allocate } = allocator();
    const [taken, copies] = copiesDuring(modules, () => gb.takeFile(makeRequest, path, allocate));
    assert.equal(taken.success, true, taken.error);
    assert.deepEqual(taken, { success: true, size: targets[0].bytes.length });
    assert.equal(targets[0].label, path);
    assert.equal(copies.filter(({ into }) => into === targets[0].bytes).length, 1, `${path} is copied out once`);
    assert.equal(maker.FS.analyzePath(path).exists, false, `${path} is taken out of the instance`);
    assert.deepEqual(gb.putFile(put(path), targets[0].bytes), { success: true });
  }
  const [useRequest, useInput, labels] = use(made);
  const run = () => {
    const { targets, allocate } = allocator();
    const reply = gb.batch({ ...useRequest, batch_id: 2 }, payload(useInput), allocate);
    assert.equal(reply.success, true, reply.error);
    assert.deepEqual(reply.outputs.map((output) => output.label), labels);
    return targets.map((target) => target.bytes);
  };
  const first = run();
  // The maker's fingerprint evicts the instance that used the files
  // (maxInstances is 1), so the next use runs on a new instance, which
  // holds the files the host put.
  assert.equal(gb.batch({ ...makeRequest, batch_id: 3 }, payload(makeInput), allocator().allocate).success, true);
  const count = modules.length;
  const second = run();
  assert.equal(modules.length, count + 1, 'a new instance');
  assert.deepEqual(second, first);
  assert.deepEqual(held(modules), NONE_HELD);
});

test('a put file is copied in once, is in every instance, read-only, and removeFile takes it out of each', served, () => {
  const { gb, modules } = host();
  const input = payload(family.payload);
  gb.batch(batch(family.configs[0]), input, allocator().allocate);
  gb.batch(batch(family.configs[1]), input, allocator().allocate);
  assert.equal(modules.length, 2);
  const view = bytes(1000);
  const content = view.slice();
  const [reply, copies] = copiesDuring(modules, () => gb.putFile('/work/data/a.bin', view));
  assert.deepEqual(reply, { success: true });
  assert.equal(copies.filter(({ from }) => from?.buffer === view.buffer).length, 1, 'copied in once');
  assert.equal(
    copies.filter(({ from }) => from?.length === view.length).length,
    1,
    'and not again for each instance',
  );
  assert.equal(gb.stats().copies.bytesIn, input.length * 2 + view.length);
  // The caller's memory is its own again.
  view.fill(0);
  gb.batch(batch(family.configs[2]), input, allocator().allocate);
  assert.equal(modules.length, 3, 'an instance made after the put');
  for (const [i, module] of modules.entries()) {
    assert.deepEqual(module.FS.readFile('/work/data/a.bin'), content, `instance ${i}`);
    assert.throws(() => module.FS.open('/work/data/a.bin', 'r+'), (error) => error.errno === EACCES, `instance ${i}`);
  }
  assert.deepEqual(gb.removeFile('/work/data/a.bin'), { success: true });
  for (const [i, module] of modules.entries()) {
    assert.equal(module.FS.analyzePath('/work/data/a.bin').exists, false, `instance ${i}`);
  }
  assert.match(gb.removeFile('/work/data/a.bin').error, /not a file the host put/);
});

test('putFile refuses a path that is not absolute and plain, or that clashes with a directory or a file', served, () => {
  const { gb } = host();
  const one = new Uint8Array([1]);
  for (const path of ['work/a', '/work/../a', '/work/./a', '/work//a', '/work/a/', '/', '/dev/x', '/proc/self/x']) {
    const reply = gb.putFile(path, one);
    assert.equal(reply.success, false, path);
    assert.match(reply.error, /path/, path);
  }
  assert.deepEqual(gb.putFile('/work/a', one), { success: true });
  // The host's own files: one where a directory would be, a directory of them.
  assert.match(gb.putFile('/work/a/b', one).error, /\/work\/a is a file/);
  assert.match(gb.putFile('/work', one).error, /\/work is a directory/);
  // Every instance's own directories.
  assert.match(gb.putFile('/tmp', one).error, /\/tmp is a directory/);
  assert.deepEqual(gb.putFile('/work/a', new Uint8Array([2])), { success: true }, 'a put file is replaced');
});

test('takeFile refuses a fingerprint no instance serves, a path with no file, a put file and an unknown tool', served, () => {
  const { gb } = host();
  const request = batch(family.configs[0]);
  assert.match(gb.takeFile(request, '/tmp/x', fail).error, /no instance serves/);
  assert.equal(gb.batch(request, payload(family.payload), allocator().allocate).success, true);
  assert.match(gb.takeFile(request, '/tmp/none', fail).error, /no file \/tmp\/none/);
  assert.match(gb.takeFile(request, '/tmp', fail).error, /no file \/tmp/);
  assert.deepEqual(gb.putFile('/work/p', new Uint8Array([1, 2])), { success: true });
  assert.match(gb.takeFile(request, '/work/p', fail).error, /put/);
  assert.deepEqual(gb.takeFile({ tool: 'nope', config: {} }, '/tmp/x', fail), {
    success: false,
    error: 'Unknown tool: nope',
  });
});
