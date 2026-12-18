// The Worker host's coordinator, throwing as it answers a request of the
// kind POISON (the refusal that names the kind cannot be encoded): an
// exception in the coordinator as it handles a mailbox, in the pass that
// took it. Node only (a browser Worker would resolve the coordinator's own
// files against this script's URL).

'use strict';

const POISON = 'gpl-boundary-test-poison';
const stringify = JSON.stringify;
JSON.stringify = function (value, ...rest) {
  if (typeof value?.error === 'string' && value.error.includes(POISON)) {
    throw new Error(`a reply naming ${POISON}`);
  }
  return stringify.call(this, value, ...rest);
};
require('../coordinator.js');
