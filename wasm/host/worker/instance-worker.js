// An instance Worker: one instance of a family's module (../instance.js) in
// a Worker of its own, which handles what it is posted one message at a
// time, in order. A classic script, run as a browser Worker or a node
// worker_threads Worker. The module's loader is named where the Worker is
// started: in a browser by the `loader` parameter of the Worker's URL (an
// absolute URL), under node by its workerData's `loader` (a path).
//
// The module built with threads starts a pool of Workers for its pthreads,
// `poolSize` of them, and this Worker answers `load` once they have loaded
// the module: a Worker started later would start only when this Worker's
// event loop turns, and this Worker blocks while a call runs. In a browser
// each runs the script of the Worker that started it, this one at the same
// URL, named `em-pthread`: such a Worker only loads the module's loader,
// which runs the pthread. Under node the loader starts them from its own
// file.
//
// Messages, each answered by one message (a failure the handler did not
// expect by {error}), which carries `copies`: the copies this Worker has made
// between the region and its instance, {in, bytesIn, out, bytesOut}.
// `region` is the host's shared WebAssembly.Memory (PROTOCOL.md): a payload
// is read from it, and outputs written into it.
//   {load: {family, wasm, poolSize, region}}
//       → {loaded: {shared}}
//   {call: {request, payload}}: payload {offset, length} in the region, or
//   null; the input's one copy is from there into the instance
//       → {reply, held}: the reply, parsed; `held` if it has outputs, which
//         stay in the instance until give or free
//       → {refused: message}: the module's memory has no room for the
//         request or the input; the instance serves on
//       → {failed: message}: a trap or an exception: the instance is
//         unusable
//   {give: {offsets}}: copy each held output into the region at its
//   offset (one offset for each), then free the reply
//       → {given: count} (0 when none is held), or {failed: message} if
//         the free fails
//   {free: {}}: free the held reply
//       → {freed: count} (0 when none is held), or {failed: message}
//   {put: {path, bytes}} → {put: path}: mounted read-only, not copied
//                          (canOwn)
//   {take: {path}}       → {bytes}: the file, copied out

'use strict';

(() => {
  const node = typeof importScripts !== 'function';

  if (!node && self.name === 'em-pthread') {
    importScripts(new URL(self.location.href).searchParams.get('loader'));
    return;
  }

  const threads = node ? require('node:worker_threads') : null;
  const { EMPTY, Instance, ModuleFailure, Refusal, loadFactory, mount } = node
    ? require('../instance.js')
    : (importScripts(new URL('../instance.js', self.location.href).href), self.GplBoundaryInstance);
  const loader = node ? threads.workerData?.loader : new URL(self.location.href).searchParams.get('loader');

  const post = (message) => (node ? threads.parentPort.postMessage(message) : self.postMessage(message));

  // The module's factory, from its loader.
  function factory(family) {
    if (typeof loader !== 'string' || loader === '') {
      throw new Error('no loader: name it where the Worker is started');
    }
    return loadFactory(family, loader);
  }

  let instance = null;
  let region = null;
  // The reply of the last call, while its outputs are held: {handle,
  // outputs}.
  let held = null;
  const copies = { in: 0, bytesIn: 0, out: 0, bytesOut: 0 };

  function loaded() {
    if (instance === null) {
      throw new Error('no module loaded');
    }
    return instance;
  }

  // `length` bytes of the region at `offset`, viewed afresh (it may have
  // grown).
  const inRegion = (offset, length) => new Uint8Array(region.buffer, offset, length);

  // Run `body` on the instance: a refusal or a failure of the module is an
  // answer, anything else a fault.
  function guarded(body) {
    try {
      return body();
    } catch (error) {
      if (error instanceof Refusal) {
        return { refused: error.message };
      }
      if (error instanceof ModuleFailure) {
        held = null;
        return { failed: error.message };
      }
      throw error;
    }
  }

  const HANDLERS = {
    async load({ family, wasm, poolSize, region: memory }) {
      if (instance !== null) {
        throw new Error(`loaded already (family ${instance.family})`);
      }
      if (!(memory instanceof WebAssembly.Memory)) {
        throw new Error('load: region: the host\'s WebAssembly.Memory');
      }
      region = memory;
      instance = new Instance(family, { factory: factory(family), wasm }, copies, { poolSize });
      await instance.ready;
      return { loaded: { shared: instance.shared } };
    },

    call({ request, payload }) {
      const into = loaded();
      if (held !== null) {
        throw new Error('call: the last reply is still held: give or free it first');
      }
      return guarded(() => {
        const input = payload ? inRegion(payload.offset, payload.length) : EMPTY;
        const { reply, handle } = into.send(request, input);
        const outputs = reply.success ? (reply.outputs ?? []) : [];
        if (outputs.length === 0) {
          into.release(handle);
          return { reply, held: false };
        }
        held = { handle, outputs };
        return { reply, held: true };
      });
    },

    give({ offsets }) {
      const into = loaded();
      if (held === null) {
        return { given: 0 };
      }
      if (!Array.isArray(offsets) || offsets.length !== held.outputs.length) {
        throw new Error(`give: ${offsets?.length} offsets for ${held.outputs.length} outputs`);
      }
      return guarded(() => {
        const { handle, outputs } = held;
        held = null;
        outputs.forEach(({ ptr, size }, i) => into.copyOut(ptr, size, inRegion(offsets[i], size)));
        into.release(handle);
        return { given: outputs.length };
      });
    },

    free() {
      const into = loaded();
      if (held === null) {
        return { freed: 0 };
      }
      return guarded(() => {
        const { handle, outputs } = held;
        held = null;
        into.release(handle);
        return { freed: outputs.length };
      });
    },

    put({ path, bytes }) {
      mount(loaded().module.FS, path, bytes);
      return { put: path };
    },

    take({ path }) {
      return { bytes: loaded().module.FS.readFile(path) };
    },
  };

  async function handle(message) {
    try {
      const [kind, ...more] = Object.keys(message ?? {});
      const handler = HANDLERS[kind];
      if (handler === undefined || more.length > 0) {
        throw new Error(`not a message: ${JSON.stringify(Object.keys(message ?? {}))}`);
      }
      post({ ...(await handler(message[kind])), copies: { ...copies } });
    } catch (error) {
      post({ error: error?.message ?? String(error), copies: { ...copies } });
    }
  }

  // One message at a time, in the order posted.
  let queue = Promise.resolve();
  const receive = (message) => {
    queue = queue.then(() => handle(message));
  };
  if (node) {
    threads.parentPort.on('message', receive);
  } else {
    self.onmessage = (event) => receive(event.data);
  }
})();
