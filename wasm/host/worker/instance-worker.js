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
// Messages, each answered by one message, or by {error}:
//   {load: {family, wasm, poolSize}}  → {loaded: {shared}}
//   {call: {request, payload}}        → {reply, outputs}: the reply, and
//                                       each output's bytes, copied out
//   {put: {path, bytes}}              → {put: path}: mounted read-only, not
//                                       copied (canOwn)
//   {take: {path}}                    → {bytes}: the file, copied out

'use strict';

(() => {
  const node = typeof importScripts !== 'function';

  if (!node && self.name === 'em-pthread') {
    importScripts(new URL(self.location.href).searchParams.get('loader'));
    return;
  }

  const threads = node ? require('node:worker_threads') : null;
  const { EMPTY, Instance, mount } = node
    ? require('../instance.js')
    : (importScripts(new URL('../instance.js', self.location.href).href), self.GplBoundaryInstance);
  const loader = node ? threads.workerData?.loader : new URL(self.location.href).searchParams.get('loader');

  const post = (message) => (node ? threads.parentPort.postMessage(message) : self.postMessage(message));

  // The module's factory, from its loader.
  function factory() {
    if (typeof loader !== 'string' || loader === '') {
      throw new Error('no loader: name it where the Worker is started');
    }
    if (node) {
      return require(loader);
    }
    importScripts(loader);
    return self.createGplBoundary;
  }

  let instance = null;
  const copies = { in: 0, bytesIn: 0, out: 0, bytesOut: 0 };

  function loaded() {
    if (instance === null) {
      throw new Error('no module loaded');
    }
    return instance;
  }

  const HANDLERS = {
    async load({ family, wasm, poolSize }) {
      if (instance !== null) {
        throw new Error(`loaded already (family ${instance.family})`);
      }
      instance = new Instance(family, { factory: factory(), wasm }, copies, { poolSize });
      await instance.ready;
      return { loaded: { shared: instance.shared } };
    },

    call({ request, payload }) {
      const into = loaded();
      return into.call(request, payload ? new Uint8Array(payload) : EMPTY, (reply) => {
        const outputs = (reply.outputs ?? []).map(({ ptr, size }) => {
          const bytes = new Uint8Array(size);
          into.copyOut(ptr, size, bytes);
          return bytes;
        });
        return { reply, outputs };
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
      post(await handler(message[kind]));
    } catch (error) {
      post({ error: error?.message ?? String(error) });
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
