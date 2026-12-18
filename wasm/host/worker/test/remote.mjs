// One Worker-host session at a time, opened, posted jobs one by one and
// closed by a test that drives it from outside: the Worker-host replay
// (../replay.test.mjs), in node and in a browser page over the DevTools
// protocol, whose calls take and return JSON, so bytes travel as base64.

import { session } from './hosts.mjs';
import { asset, assetPath, bytes, node } from './workers.mjs';

let host = null;

const toBase64 = (buffer) => (node ? Buffer.from(buffer).toString('base64') : new Uint8Array(buffer).toBase64());
const fromBase64 = (text) => (node ? Uint8Array.from(Buffer.from(text, 'base64')) : Uint8Array.fromBase64(text)).buffer;

// Open a session: a host serving `variant`'s module (a family's, or the one
// built with threads, as its family) and driven by `producer` (`threads`
// the variant with threads, for the c producer).
export async function open({ producer, threads, variant }) {
  if (host !== null) {
    throw new Error('remote: a session is open');
  }
  const family = variant.replace(/-threads$/, '');
  const loader = `${variant}/gpl-boundary.js`;
  const entries = {
    [family]: { loader: node ? assetPath(loader) : asset(loader), wasm: await bytes(`${variant}/gpl_boundary.wasm`) },
  };
  host = await session({ producer, threads }, [], { entries });
}

// Post `request` with `payload` (base64, or null for none) and return
// how it ended (as the producer reports a job's end), its outputs base64.
export async function job(request, payload) {
  const [[ended]] = await host.steps([{ jobs: [{ request, ...(payload !== null && { payload: fromBase64(payload) }) }] }]);
  const { outputs = [], ...rest } = ended;
  return { ...rest, outputs: outputs.map(toBase64) };
}

export async function close() {
  const opened = host;
  host = null;
  await opened?.close();
}
