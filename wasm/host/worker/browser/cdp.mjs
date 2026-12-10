// Chrome for the browser tests, driven over the DevTools protocol on a pipe
// (--remote-debugging-pipe: Chrome reads commands from its fd 3 and writes
// replies and events to its fd 4, each a JSON message ended by a NUL byte;
// no port, no WebSocket). A page it opens is attached with every Worker it
// starts, nested Workers too (auto-attach, with flattened sessions), so their
// console output and uncaught exceptions reach the test.

import { spawn } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';

// How long a command may take before the test fails rather than hangs.
const COMMAND_TIMEOUT_MS = 120_000;
// How long Chrome may take to exit once asked to.
const EXIT_TIMEOUT_MS = 10_000;
// Each attached target: paused until it is attached in turn, so nothing it
// logs or throws is missed.
const AUTO_ATTACH = { autoAttach: true, waitForDebuggerOnStart: true, flatten: true };

class Connection {
  constructor(input, output) {
    this.output = output;
    this.nextId = 1;
    this.pending = new Map();
    this.listeners = new Set();
    this.closed = null;
    let partial = [];
    input.on('data', (chunk) => {
      let start = 0;
      for (let end; (end = chunk.indexOf(0, start)) !== -1; start = end + 1) {
        partial.push(chunk.subarray(start, end));
        const text = Buffer.concat(partial).toString('utf8');
        partial = [];
        this.dispatch(JSON.parse(text));
      }
      if (start < chunk.length) {
        partial.push(chunk.subarray(start));
      }
    });
    input.on('close', () => this.fail(new Error('Chrome closed its DevTools pipe')));
    input.on('error', (error) => this.fail(error));
    output.on('error', (error) => this.fail(error));
  }

  // Send `method` (to `sessionId`'s target, or the browser) and return its
  // result; a protocol error, or no reply in time, rejects.
  send(method, params = {}, sessionId = undefined) {
    if (this.closed) {
      return Promise.reject(this.closed);
    }
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`${method}: no reply in ${COMMAND_TIMEOUT_MS} ms`));
      }, COMMAND_TIMEOUT_MS);
      this.pending.set(id, { method, resolve, reject, timer });
      this.output.write(`${JSON.stringify({ id, method, params, sessionId })}\0`);
    });
  }

  dispatch(message) {
    if (message.id === undefined) {
      for (const listener of this.listeners) {
        listener(message);
      }
      return;
    }
    const call = this.pending.get(message.id);
    if (call === undefined) {
      return;
    }
    this.pending.delete(message.id);
    clearTimeout(call.timer);
    if (message.error) {
      const data = message.error.data ? ` (${message.error.data})` : '';
      call.reject(new Error(`${call.method}: ${message.error.message}${data}`));
    } else {
      call.resolve(message.result);
    }
  }

  fail(error) {
    if (this.closed) {
      return;
    }
    this.closed = error;
    for (const { reject, timer } of this.pending.values()) {
      clearTimeout(timer);
      reject(error);
    }
    this.pending.clear();
  }
}

// A remote object as one word of a console line.
function describe(object) {
  if ('value' in object) {
    return typeof object.value === 'string' ? object.value : JSON.stringify(object.value);
  }
  return object.description ?? object.unserializableValue ?? object.type;
}

// An exception's text: its description (message and stack) when there is one.
function exceptionText(details) {
  return details.exception?.description ?? details.text;
}

class Page {
  constructor(connection, targetId, sessionId) {
    this.connection = connection;
    this.targetId = targetId;
    this.sessionId = sessionId;
    // Each attached session: the page's and its Workers', with what it is.
    this.sessions = new Map([[sessionId, { type: 'page', url: '' }]]);
    // Console lines and uncaught exceptions, each `<url>: <text>`, from the
    // page and its Workers.
    this.log = [];
    // The uncaught exceptions alone.
    this.errors = [];
    this.loaded = null;
    this.listener = (message) => this.event(message);
    connection.listeners.add(this.listener);
  }

  event({ method, params, sessionId }) {
    const session = this.sessions.get(sessionId);
    if (session === undefined) {
      return;
    }
    const where = session.url || session.type;
    switch (method) {
      case 'Target.attachedToTarget':
        this.attach(params.sessionId, params.targetInfo);
        break;
      case 'Target.detachedFromTarget':
        this.sessions.delete(params.sessionId);
        break;
      case 'Runtime.consoleAPICalled':
        this.log.push(`${where}: console.${params.type}: ${params.args.map(describe).join(' ')}`);
        break;
      case 'Runtime.exceptionThrown': {
        const text = `${where}: uncaught: ${exceptionText(params.exceptionDetails)}`;
        this.log.push(text);
        this.errors.push(text);
        break;
      }
      case 'Page.loadEventFired':
        this.loaded?.();
        break;
    }
  }

  // A target the page started (a Worker): listen to it and to what it
  // starts, then let it run. It is resumed whatever else fails, so a test
  // never waits on a Worker paused here.
  async attach(sessionId, { type, url }) {
    this.sessions.set(sessionId, { type, url });
    try {
      await Promise.all([
        this.connection.send('Runtime.enable', {}, sessionId),
        this.connection.send('Target.setAutoAttach', AUTO_ATTACH, sessionId),
      ]);
    } catch (error) {
      this.log.push(`${url}: not attached: ${error.message}`);
    } finally {
      this.connection.send('Runtime.runIfWaitingForDebugger', {}, sessionId).catch(() => {});
    }
  }

  async goto(url) {
    const loaded = new Promise((resolve) => (this.loaded = resolve));
    const { errorText } = await this.connection.send('Page.navigate', { url }, this.sessionId);
    if (errorText) {
      throw new Error(`${url}: ${errorText}`);
    }
    await loaded;
    this.sessions.get(this.sessionId).url = url;
  }

  // Evaluate `expression` in the page and return its value (a promise's,
  // once it settles), which must be JSON. An exception throws, with the
  // page's log.
  async evaluate(expression) {
    const { result, exceptionDetails } = await this.connection.send(
      'Runtime.evaluate',
      { expression, awaitPromise: true, returnByValue: true },
      this.sessionId,
    );
    if (exceptionDetails) {
      const log = this.log.length > 0 ? `\npage log:\n  ${this.log.join('\n  ')}` : '';
      throw new Error(`in the page: ${exceptionText(exceptionDetails)}${log}`);
    }
    return result.value;
  }

  // The browser's targets of `type` (all of them, not this page's alone).
  async targets(type) {
    const { targetInfos } = await this.connection.send('Target.getTargets');
    return targetInfos.filter((target) => target.type === type);
  }

  async close() {
    this.connection.listeners.delete(this.listener);
    await this.connection.send('Target.closeTarget', { targetId: this.targetId }).catch(() => {});
  }
}

class Browser {
  constructor(child, connection, profile) {
    this.child = child;
    this.connection = connection;
    this.profile = profile;
  }

  // A new page at `url`, attached with its Workers, once it has loaded.
  async open(url) {
    const { targetId } = await this.connection.send('Target.createTarget', { url: 'about:blank' });
    const { sessionId } = await this.connection.send('Target.attachToTarget', { targetId, flatten: true });
    const page = new Page(this.connection, targetId, sessionId);
    await Promise.all([
      this.connection.send('Runtime.enable', {}, sessionId),
      this.connection.send('Page.enable', {}, sessionId),
      this.connection.send('Target.setAutoAttach', AUTO_ATTACH, sessionId),
    ]);
    await page.goto(url);
    return page;
  }

  // Ask Chrome to exit (killing it if it does not in time), and remove its
  // profile.
  async close() {
    const exited = new Promise((resolve) => {
      if (this.child.exitCode !== null || this.child.signalCode !== null) {
        resolve();
      } else {
        this.child.once('exit', resolve);
      }
    });
    this.connection.send('Browser.close').catch(() => {});
    const timer = setTimeout(() => this.child.kill('SIGKILL'), EXIT_TIMEOUT_MS);
    await exited;
    clearTimeout(timer);
    rmSync(this.profile, { recursive: true, force: true });
  }
}

// Start `chrome` (a path) headless, with a new profile under `scratch`.
export async function launchChrome({ chrome, scratch }) {
  mkdirSync(scratch, { recursive: true });
  const profile = mkdtempSync(join(scratch, 'chrome-'));
  const child = spawn(
    chrome,
    [
      '--headless=new',
      // Chrome's sandbox needs unprivileged user namespaces, which
      // ubuntu-24.04 restricts.
      '--no-sandbox',
      '--remote-debugging-pipe',
      `--user-data-dir=${profile}`,
      '--no-first-run',
      '--no-default-browser-check',
      '--disable-extensions',
      '--disable-background-networking',
      '--disable-component-update',
      '--disable-sync',
      'about:blank',
    ],
    { stdio: ['ignore', 'ignore', 'pipe', 'pipe', 'pipe'] },
  );
  // The end of what Chrome wrote to stderr, for a launch that fails.
  let stderr = '';
  child.stderr.on('data', (chunk) => {
    stderr = (stderr + chunk.toString('utf8')).slice(-8192);
  });
  const started = new Promise((resolve, reject) => {
    child.once('spawn', resolve);
    child.once('error', reject);
  });
  try {
    await started;
  } catch (error) {
    rmSync(profile, { recursive: true, force: true });
    throw new Error(`${chrome} did not start: ${error.message}`);
  }
  const connection = new Connection(child.stdio[4], child.stdio[3]);
  const browser = new Browser(child, connection, profile);
  try {
    await connection.send('Browser.getVersion');
  } catch (error) {
    await browser.close();
    throw new Error(`${chrome} did not answer over its DevTools pipe: ${error.message}\n${stderr}`);
  }
  return browser;
}
