// A host for the tests: loads the module a variant's build wrote and calls
// its exports as a host does. It is the ABI's own test host, kept apart from
// the inline host (wasm/host/inline/host.js) so that the module's tests do
// not rest on the host built on it.
//
// GB_MODULE is the module's loader, gpl-boundary.js, which
// scripts/build-wasm.sh writes beside gpl_boundary.wasm and prints. The
// WebAssembly is read once; each instance (`instantiate`) compiles it and
// gets its own memory and file system.

import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';

const loader = process.env.GB_MODULE;
if (!loader) {
  throw new Error('GB_MODULE: set it to the module loader scripts/build-wasm.sh prints');
}
export const createGplBoundary = createRequire(import.meta.url)(loader);
// An ArrayBuffer: the loader copies a typed array it is given for each
// instance, and views an ArrayBuffer.
export const wasmBinary = await readFile(join(dirname(loader), 'gpl_boundary.wasm')).then((bytes) =>
  bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength),
);

// The module's exports, as the loader names them.
export const EXPORTS = [
  '_gb_abi_version',
  '_gb_alloc',
  '_gb_dealloc',
  '_gb_call',
  '_gb_reply_json',
  '_gb_reply_json_len',
  '_gb_reply_free',
];

// A new instance of the module. `options` are the factory's (a test passes
// `printErr`, which gets what the instance writes to stderr).
export async function instantiate(options = {}) {
  const module = await createGplBoundary({ ...options, wasmBinary });
  return new Instance(module);
}

export class Instance {
  constructor(module) {
    this.module = module;
  }

  // Module memory, viewed afresh: when memory grows its buffer is
  // replaced, and a view of the old one is empty (or, in the threads
  // variant, ends where memory did).
  memory() {
    return new Uint8Array(this.module.wasmMemory.buffer);
  }

  // A new block holding `bytes`: its address, or 0 for no bytes.
  write(bytes) {
    if (bytes.length === 0) {
      return 0;
    }
    const block = this.module._gb_alloc(bytes.length) >>> 0;
    if (block === 0) {
      throw new Error(`gb_alloc(${bytes.length}) returned null`);
    }
    this.memory().set(bytes, block);
    return block;
  }

  // Send `request` (an object, sent as JSON) with `payload` (bytes, or
  // none) and return the reply, parsed; each of a batch's outputs gains its
  // bytes, copied out before the reply is freed. An exception from the
  // module (a trap) loses the instance: the caller discards it.
  call(request, payload = new Uint8Array()) {
    const json = new TextEncoder().encode(JSON.stringify(request));
    const requestBlock = this.write(json);
    let payloadBlock;
    try {
      payloadBlock = this.write(payload);
    } catch (error) {
      this.module._gb_dealloc(requestBlock, json.length);
      throw error;
    }
    // The payload is the module's from here on.
    const reply = this.module._gb_call(requestBlock, json.length, payloadBlock, payload.length) >>> 0;
    this.module._gb_dealloc(requestBlock, json.length);
    const at = this.module._gb_reply_json(reply) >>> 0;
    const length = this.module._gb_reply_json_len(reply) >>> 0;
    // Copied out (slice), and so readable after the reply is freed.
    const memory = this.memory();
    const parsed = JSON.parse(new TextDecoder().decode(memory.slice(at, at + length)));
    for (const output of parsed.outputs ?? []) {
      output.bytes = memory.slice(output.ptr, output.ptr + output.size);
    }
    this.module._gb_reply_free(reply);
    return parsed;
  }
}
