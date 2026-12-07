// The inline host's files: put into every instance, read-only, and taken
// out of the instance a tool wrote them in. See fixtures.mjs.

import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  NONE_HELD,
  allocator,
  assertOneCopyEachWay,
  batch,
  copiesDuring,
  fail,
  family,
  fingerprint,
  held,
  host,
  inLargerBuffer,
  live,
  payload,
  served,
  variant,
  withFiles,
} from './fixtures.mjs';

// emscripten's errno for a file opened against its mode (WASI's EACCES).
const EACCES = 2;

// `length` bytes as a caller's view of them: in a larger buffer.
function bytes(length) {
  return inLargerBuffer(Uint8Array.from({ length }, (_, i) => i % 251));
}

function run(gb, config) {
  const reply = gb.batch(batch(config), payload(family.payload), allocator().allocate);
  assert.equal(reply.success, true, reply.error);
}

function tool(request) {
  return { tool: request.tool, config: request.config };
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
    const written = maker.FS.readFile(path);
    // The file's bytes in the instance (MEMFS keeps them in its node).
    const { contents } = maker.FS.analyzePath(path).object;
    const { targets, allocate } = allocator();
    const [taken, copies] = copiesDuring(modules, () => gb.takeFile(tool(makeRequest), path, allocate));
    assert.deepEqual(taken, { success: true, size: written.length });
    assert.equal(targets[0].label, path);
    assert.deepEqual(targets[0].bytes, written, `${path}, as the tool wrote it`);
    const fromFile = copies.filter(({ from }) => from?.buffer === contents.buffer);
    assert.equal(fromFile.length, 1, `${path} is copied out of the instance once`);
    assert.equal(fromFile[0].into, targets[0].bytes, `${path}, into what allocate gave`);
    assert.equal(copies.filter(({ into }) => into === targets[0].bytes).length, 1, `${path} is copied out once`);
    assert.equal(maker.FS.analyzePath(path).exists, false, `${path} is taken out of the instance`);
    assert.deepEqual(gb.putFile(put(path), targets[0].bytes), { success: true });
  }
  const [useRequest, useInput, labels] = use(made);
  const run = () => {
    const { targets, allocate } = allocator();
    const input = payload(useInput);
    const [reply, copies] = copiesDuring(modules, () => gb.batch({ ...useRequest, batch_id: 2 }, input, allocate));
    assert.equal(reply.success, true, reply.error);
    assert.deepEqual(reply.outputs.map((output) => output.label), labels);
    assertOneCopyEachWay(copies, input, targets);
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

test('an instance serves the fingerprint of its first batch, which failed; its context opens on a later batch', withFiles, () => {
  const { gb, modules } = host();
  const { make, wrote, put, use } = family.files;
  const [makeRequest, makeInput] = make;
  const made = gb.batch(makeRequest, payload(makeInput), allocator().allocate);
  assert.equal(made.success, true, made.error);
  const [useRequest, useInput] = use(made);
  // Its files are not put yet: the batch fails, and its instance serves
  // its fingerprint.
  const failed = gb.batch(useRequest, payload(useInput), fail);
  assert.equal(failed.success, false);
  const count = modules.length;
  const serving = gb.stats().instances.map((instance) => instance.fingerprint);
  for (const path of wrote(made)) {
    const { targets, allocate } = allocator();
    assert.equal(gb.takeFile(tool(makeRequest), path, allocate).success, true);
    assert.equal(gb.putFile(put(path), targets[0].bytes).success, true);
  }
  const reply = gb.batch(useRequest, payload(useInput), allocator().allocate);
  assert.equal(reply.success, true, reply.error);
  assert.equal(modules.length, count, 'on the same instance');
  assert.deepEqual(gb.stats().instances.map((instance) => instance.fingerprint), serving);
});

test('a put file is copied in once, is in every instance, shared and read-only, and removeFile takes it out of each', served, () => {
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
  assert.equal(gb.stats().copies.bytesIn, input.length * 2 + view.length);
  // The caller's memory is its own again.
  view.fill(0);
  gb.batch(batch(family.configs[2]), input, allocator().allocate);
  assert.equal(modules.length, 3, 'an instance made after the put');
  // One copy, the host's, in every instance (MEMFS keeps a file's bytes in
  // its node's contents).
  const shared = modules[0].FS.analyzePath('/work/data/a.bin').object.contents.buffer;
  for (const [i, module] of modules.entries()) {
    assert.deepEqual(module.FS.readFile('/work/data/a.bin'), content, `instance ${i}`);
    assert.equal(module.FS.analyzePath('/work/data/a.bin').object.contents.buffer, shared, `instance ${i} shares it`);
    assert.throws(() => module.FS.open('/work/data/a.bin', 'r+'), (error) => error.errno === EACCES, `instance ${i}`);
  }
  assert.deepEqual(gb.removeFile('/work/data/a.bin'), { success: true });
  for (const [i, module] of modules.entries()) {
    assert.equal(module.FS.analyzePath('/work/data/a.bin').exists, false, `instance ${i}`);
  }
  assert.match(gb.removeFile('/work/data/a.bin').error, /not a file the host put/);
});

test('a tool may replace a put file in its own instance; the host\'s copy stays, for the other instances', { skip: served.skip || (variant !== 'prodigal' && 'prodigal-train writes by renaming over its path') }, () => {
  const { gb, modules } = host();
  const put = bytes(100);
  assert.deepEqual(gb.putFile('/work/model.bin', put), { success: true });
  const trained = gb.batch(
    { tool: 'prodigal-train', config: { training_path: '/work/model.bin' } },
    payload('anthus'),
    allocator().allocate,
  );
  assert.equal(trained.success, true, trained.error);
  assert.notDeepEqual(modules[0].FS.readFile('/work/model.bin'), put);
  gb.batch(batch(family.configs[0]), payload(family.payload), allocator().allocate);
  assert.deepEqual(modules[1].FS.readFile('/work/model.bin'), put.slice(), 'a new instance holds the put bytes');
  assert.deepEqual(gb.removeFile('/work/model.bin'), { success: true });
  assert.equal(modules[0].FS.analyzePath('/work/model.bin').exists, false, 'the tool\'s file is removed too');
});

test('putFile refuses a path that is not absolute and plain, or that clashes with a directory or a file', served, () => {
  const { gb, modules } = host();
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
  assert.deepEqual(modules[0].FS.readFile('/work/a'), new Uint8Array([2]));
  // The directory a removed put file leaves is empty, and replaced.
  assert.deepEqual(gb.putFile('/work/d/x', one), { success: true });
  assert.deepEqual(gb.removeFile('/work/d/x'), { success: true });
  assert.deepEqual(gb.putFile('/work/d', one), { success: true });
  assert.deepEqual(modules[0].FS.readFile('/work/d'), one);
});

test('putFile refuses a path under a file, or at a directory holding one, that a tool wrote in an instance alive', served, () => {
  const { gb, modules } = host();
  const [module] = modules;
  // As a tool writes them: in the instance's own file system only.
  module.FS.writeFile('/out', new Uint8Array([1]));
  module.FS.mkdirTree('/made/dir');
  module.FS.writeFile('/made/dir/f', new Uint8Array([1]));
  const one = new Uint8Array([1]);
  assert.match(gb.putFile('/out/x', one).error, /\/out is a file in an instance/);
  assert.match(gb.putFile('/made/dir', one).error, /\/made\/dir is a directory in an instance/);
  assert.match(gb.putFile('/made', one).error, /\/made is a directory in an instance/);
  assert.equal(module.FS.analyzePath('/made/dir/f').exists, true, 'the tool\'s file stays');
  assert.deepEqual(live(gb), [null], 'the instance serves on');
});

test('an instance alive that cannot hold a put file is dropped; the others, and those made later, hold it', served, () => {
  const { gb, modules } = host();
  const [a, b] = family.configs;
  run(gb, a);
  run(gb, b);
  const [first, second] = modules;
  first.FS.writeFile = () => {
    throw new first.FS.ErrnoError(28);
  };
  const one = new Uint8Array([1]);
  assert.deepEqual(gb.putFile('/work/f', one), { success: true });
  assert.deepEqual(live(gb), [fingerprint(b)]);
  assert.deepEqual(second.FS.readFile('/work/f'), one);
  run(gb, a);
  assert.equal(modules.length, 3, 'a new instance for the dropped one\'s fingerprint');
  assert.deepEqual(modules[2].FS.readFile('/work/f'), one);
});

test('takeFile refuses a fingerprint no instance serves, a path with no file, a put file and an unknown tool', served, () => {
  const { gb } = host();
  const request = { tool: family.tool, config: family.configs[0] };
  assert.match(gb.takeFile(request, '/tmp/x', fail).error, /no instance serves/);
  assert.equal(gb.batch(batch(family.configs[0]), payload(family.payload), allocator().allocate).success, true);
  assert.match(gb.takeFile(request, '/tmp/none', fail).error, /no file \/tmp\/none/);
  assert.match(gb.takeFile(request, '/tmp', fail).error, /no file \/tmp/);
  assert.deepEqual(gb.putFile('/work/p', new Uint8Array([1, 2])), { success: true });
  assert.match(gb.takeFile(request, '/work/p', fail).error, /put/);
  assert.deepEqual(gb.takeFile({ tool: 'nope', config: {} }, '/tmp/x', fail), {
    success: false,
    error: 'Unknown tool: nope',
  });
});
