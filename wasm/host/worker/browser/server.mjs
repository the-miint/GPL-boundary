// A static file server for the browser tests, on the loopback interface
// only. Every response is sent with the headers that make a page
// cross-origin isolated (COOP same-origin, COEP require-corp), which
// SharedArrayBuffer and Atomics.wait in a browser need, and with CORP
// same-origin, which COEP requires of every resource the page loads. A
// Worker's script response carries them too: a dedicated Worker's isolation
// is its own script's.

import { createReadStream } from 'node:fs';
import { stat } from 'node:fs/promises';
import { createServer } from 'node:http';
import { extname, resolve, sep } from 'node:path';

const TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.json': 'application/json',
  '.wasm': 'application/wasm',
};

const ISOLATION = {
  'Cross-Origin-Opener-Policy': 'same-origin',
  'Cross-Origin-Embedder-Policy': 'require-corp',
  'Cross-Origin-Resource-Policy': 'same-origin',
  'Cache-Control': 'no-store',
};

// Serve `mounts`, {'/prefix/': directory}: a GET of /prefix/a/b is the file
// a/b under directory (the longest prefix wins). A path that leaves its
// directory, or names no file, is 404. Returns {origin, close}.
export async function serve(mounts) {
  const prefixes = Object.keys(mounts).sort((a, b) => b.length - a.length);
  for (const prefix of prefixes) {
    if (!prefix.startsWith('/') || !prefix.endsWith('/')) {
      throw new TypeError(`mount ${JSON.stringify(prefix)}: a path that starts and ends with /`);
    }
  }
  const server = createServer(async (request, response) => {
    const send = (status, text) => {
      response.writeHead(status, { ...ISOLATION, 'Content-Type': 'text/plain; charset=utf-8' });
      response.end(request.method === 'HEAD' ? undefined : text);
    };
    if (request.method !== 'GET' && request.method !== 'HEAD') {
      return send(405, 'GET or HEAD only');
    }
    let path;
    try {
      path = decodeURIComponent(new URL(request.url, 'http://localhost').pathname);
    } catch {
      return send(400, 'bad path');
    }
    const prefix = prefixes.find((p) => path.startsWith(p));
    if (prefix === undefined) {
      return send(404, 'not found');
    }
    const directory = resolve(mounts[prefix]);
    const file = resolve(directory, path.slice(prefix.length));
    if (!file.startsWith(directory + sep)) {
      return send(404, 'not found');
    }
    let info;
    try {
      info = await stat(file);
    } catch {
      return send(404, 'not found');
    }
    if (!info.isFile()) {
      return send(404, 'not found');
    }
    response.writeHead(200, {
      ...ISOLATION,
      'Content-Type': TYPES[extname(file)] ?? 'application/octet-stream',
      'Content-Length': info.size,
    });
    if (request.method === 'HEAD') {
      return response.end();
    }
    createReadStream(file)
      .on('error', () => response.destroy())
      .pipe(response);
  });
  await new Promise((done, fail) => {
    server.once('error', fail);
    server.listen(0, '127.0.0.1', done);
  });
  const { port } = server.address();
  return {
    origin: `http://127.0.0.1:${port}`,
    close: () =>
      new Promise((done) => {
        server.closeAllConnections();
        server.close(() => done());
      }),
  };
}
