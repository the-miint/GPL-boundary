// The Worker host's coordinator in an engine without Atomics.waitAsync: it
// then waits in a timed Atomics.wait and yields between waits. Node only (a
// browser Worker would resolve the coordinator's own files against this
// script's URL).

'use strict';

delete Atomics.waitAsync;
require('../coordinator.js');
