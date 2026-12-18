// What the Worker-host tests' code needs in node and in a browser alike:
// starting a Worker and reading its messages, the modules the build wrote
// (served under /dist/ in a browser, under GB_DIST in node), and replies as
// JSON to compare.

export const node = typeof process === 'object' && typeof process.versions?.node === 'string';
const threads = node ? await import('node:worker_threads') : null;
const fs = node ? await import('node:fs/promises') : null;
const path = node ? await import('node:path') : null;
const url = node ? await import('node:url') : null;

if (!node && !globalThis.crossOriginIsolated) {
  throw new Error('the page is not cross-origin isolated (COOP and COEP)');
}

// A Worker running `script` (a URL), given `workerData` under node: `post`
// to it, `next` gives its next message (rejecting for an {error} it posts,
// or its error event), `terminate` ends it.
export function start(script, { workerData } = {}) {
  const worker = node ? new threads.Worker(script, { workerData }) : new Worker(script);
  const queue = [];
  const waiting = [];
  const deliver = (item) => (waiting.length > 0 ? waiting.shift()(item) : queue.push(item));
  if (node) {
    worker.on('message', (data) => deliver({ data }));
    worker.on('error', (error) => deliver({ error }));
  } else {
    worker.onmessage = (event) => deliver({ data: event.data });
    worker.onerror = (event) => {
      event.preventDefault();
      // An ErrorEvent for an exception; a plain Event when the script did not load.
      const what = event.message ? `${event.message} (${event.filename}:${event.lineno})` : 'its script did not load';
      deliver({ error: new Error(`Worker ${script}: ${what}`) });
    };
  }
  return {
    post: (message) => worker.postMessage(message),
    async next() {
      const { data, error } = queue.length > 0 ? queue.shift() : await new Promise((r) => waiting.push(r));
      if (error) {
        throw error;
      }
      if (data.error !== undefined) {
        throw new Error(`Worker: ${data.error}`);
      }
      return data;
    },
    // Post `message` and return the next message.
    async ask(message) {
      this.post(message);
      return this.next();
    },
    terminate: () => worker.terminate(),
  };
}

// A time comparable across threads: ms since the epoch, high resolution.
export const now = () => performance.timeOrigin + performance.now();

export const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// A file the build wrote, `<variant>/<name>`: its URL (a file: URL under
// node), its path under node, and its bytes (an ArrayBuffer).
export function asset(name) {
  return node ? url.pathToFileURL(assetPath(name)).href : new URL(`/dist/${name}`, location.href).href;
}

export function assetPath(name) {
  return path.join(process.env.GB_DIST, name);
}

export async function bytes(name) {
  if (node) {
    const read = await fs.readFile(assetPath(name));
    return read.buffer.slice(read.byteOffset, read.byteOffset + read.byteLength);
  }
  const response = await fetch(asset(name));
  if (!response.ok) {
    throw new Error(`${name}: HTTP ${response.status}`);
  }
  return response.arrayBuffer();
}

// The input a variant's unit tests wrote as `<name>.arrows`.
export function payload(variant, name) {
  return bytes(`${variant}/payloads/${name}.arrows`);
}

// FNV-1a of `bytes`, as 8 hex digits.
function digest(bytes) {
  let hash = 0x811c9dc5;
  for (const byte of bytes) {
    hash = Math.imul(hash ^ byte, 0x01000193) >>> 0;
  }
  return hash.toString(16).padStart(8, '0');
}

// A batch's reply as JSON to compare with another's: each output's bytes
// (`outputs[i].bytes`, or `bytes[i]`) as their size and digest, without
// where they lay, and the result without its timing.
export function comparable(reply, bytes = reply.outputs?.map((output) => output.bytes)) {
  const outputs = (reply.outputs ?? []).map(({ label }, i) => ({
    label,
    size: bytes[i].length,
    digest: digest(bytes[i]),
  }));
  const { elapsed_ms: _, ...result } = reply.result ?? {};
  return { ...reply, result, outputs };
}
