// The Worker host's coordinator in a thread that can start only one Worker:
// its second instance Worker's constructor throws, as an engine that refuses
// a Worker does. Node only (a browser Worker would resolve the
// coordinator's own files against this script's URL).

'use strict';

const threads = require('node:worker_threads');

const { Worker } = threads;
let started = 0;
threads.Worker = class extends Worker {
  constructor(...args) {
    started += 1;
    if (started === 2) {
      throw new Error('this thread starts no more Workers');
    }
    super(...args);
  }
};
require('../coordinator.js');
