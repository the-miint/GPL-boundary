// Define checks as tests in node and in Chrome. A check runs a function of
// a test module (`run(name, options)`, code that runs in either) and
// asserts on what it returned. In node the test imports the module; in
// Chrome a page served cross-origin isolated (browser/server.mjs, with
// /wasm/ the checkout's and /dist/ GB_DIST) imports it, driven over the
// DevTools protocol (browser/cdp.mjs). The test files that use it run under
// scripts/check-wasm-hosts.sh, with GB_DIST, GB_FAMILIES and CHROME set; the
// Worker host's replay (../replay.test.mjs) uses inChrome alone, under
// scripts/check-wasm.sh, with CHROME set.

import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { after, before, describe, test } from 'node:test';
import { launchChrome } from '../browser/cdp.mjs';
import { serve } from '../browser/server.mjs';

const root = fileURLToPath(new URL('../../../..', import.meta.url));
const chrome = process.env.CHROME;
export const dist = process.env.GB_DIST;
export const families = dist ? process.env.GB_FAMILIES.split(' ') : [];
export const threadsVariant = process.env.GB_THREADS_VARIANT;
// The skip for a check of the modules: they are under GB_DIST.
export const modules = !dist && 'GB_DIST unset: scripts/check-wasm-hosts.sh sets it';

const PAGE = '/wasm/host/worker/browser/index.html';
// How long a test may take: a deadlock fails it rather than the run.
const TIMEOUT_MS = 120_000;

// Call `name` of the module served at `path` in `page`, with `args`, and
// return what it returns.
function inPage(page, path, name, ...args) {
  const list = args.map((arg) => JSON.stringify(arg)).join(', ');
  return page.evaluate(`import(${JSON.stringify(path)}).then((tests) => tests.${name}(${list}))`);
}

// Define `checks` as tests: `module` is the test module, imported, and
// `path` where it is served ('/wasm/...'). Each check is {name, title,
// where (['node', 'chrome']), skip, options, check(seen, where, t),
// pageErrors}: in Chrome no uncaught exception in the page or a Worker, or,
// with `pageErrors` (a RegExp), some, each matching it.
// `more(chrome)`, if given, defines further Chrome tests with
// chrome.open() (a page; close it), chrome.call(page, name, ...args) and
// chrome.timeout (for each test's options).
export function inNodeAndChrome({ module, path, checks, more }) {
  for (const { name, title, where, skip, options = {}, check } of checks) {
    if (where.includes('node')) {
      test(`node: ${title}`, { skip, timeout: TIMEOUT_MS }, async (t) =>
        check(await module.run(name, options), 'node', t),
      );
    }
  }

  inChrome((chrome) => {
    for (const { name, title, where, skip, options = {}, check, pageErrors } of checks) {
      if (!where.includes('chrome')) {
        continue;
      }
      test(title, { skip, timeout: TIMEOUT_MS }, async (t) => {
        const page = await chrome.open();
        try {
          check(await chrome.call(page, path, 'run', name, options), 'chrome', t);
          if (pageErrors === undefined) {
            assert.deepEqual(page.errors, [], 'no uncaught exception in the page or a Worker');
          } else {
            assert.ok(page.errors.length > 0, `an uncaught exception matching ${pageErrors}`);
            for (const error of page.errors) {
              assert.match(error, pageErrors);
            }
          }
        } finally {
          await page.close();
        }
      });
    }

    more?.({ open: chrome.open, call: (page, name, ...args) => chrome.call(page, path, name, ...args), timeout: TIMEOUT_MS });
  });
}

// Define Chrome tests on a page served cross-origin isolated, with /wasm/ the
// checkout's and /dist/ `dist` (by default GB_DIST): `define(chrome)` defines
// them with chrome.open() (a page; close it), chrome.call(page, path, name,
// ...args) (call `name` of the module served at `path`) and chrome.timeout.
export function inChrome(define, { dist: served = dist } = {}) {
  describe('chrome', { skip: !chrome && 'CHROME unset: scripts/check-wasm-hosts.sh sets it' }, () => {
    let server;
    let browser;

    before(async () => {
      server = await serve({ '/wasm/': `${root}/wasm`, ...(served && { '/dist/': served }) });
      browser = await launchChrome({ chrome, scratch: `${root}/target/scratch` });
    });

    after(async () => {
      await browser?.close();
      await server?.close();
    });

    define({ open: () => browser.open(`${server.origin}${PAGE}`), call: inPage, timeout: TIMEOUT_MS });
  });
}
