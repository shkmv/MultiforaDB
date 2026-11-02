// Faults for snapshot-scale-test.js only; loaded in its owned harness child.
'use strict';
const fs = require('fs');
const net = require('net');
const child_process = require('child_process');
const { Collection } = require('mongodb');

const spawn = child_process.spawn;
child_process.spawn = function(binary, args, options) {
  if (typeof options?.stdio?.[1] === 'number') {
    fs.writeSync(options.stdio[1], 'SCALE_LOG_HEAD\n' + 'injected prelude\n'.repeat(40));
  }
  return spawn.call(this, binary, args, options);
};

if (process.env.SCALE_TEST_PENDING_IO === '1') {
  const controllers = new WeakMap();
  const Controller = global.AbortController;
  global.AbortController = class extends Controller {
    constructor() { super(); controllers.set(this.signal, this); }
  };
  let pending = false;
  const statfs = fs.statfsSync;
  fs.statfsSync = function(...args) {
    const result = statfs.apply(this, args);
    return pending ? { ...result, bavail: 0 } : result;
  };
  const update = Collection.prototype.updateOne;
  Collection.prototype.updateOne = function(filter, operation, options) {
    if (this.collectionName !== 'counter') return update.call(this, filter, operation, options);
    const selected = options?.signal || new AbortController().signal;
    const controller = controllers.get(selected);
    if (!controller) throw new Error('test signal has no controller');
    // A broken path must reach a timing assertion, not an observation timeout.
    const watchdog = setTimeout(() => {
      console.log('SCALE_TEST_WATCHDOG: releasing a broken cancellation path');
      controller.abort(new Error('test watchdog'));
    }, 12000);
    watchdog.unref();
    selected.addEventListener('abort', () => clearTimeout(watchdog), { once: true });
    return update.call(this, filter, operation, { ...options, signal: selected });
  };
  const write = net.Socket.prototype.write;
  net.Socket.prototype.write = function(chunk, ...args) {
    if (!pending && Buffer.isBuffer(chunk) && chunk.includes(Buffer.from('update\0')) &&
        chunk.includes(Buffer.from('counter\0'))) {
      pending = true;
      console.log('SCALE_PENDING_IO: withheld a foreground command before its socket reply');
      return true;
    }
    return write.call(this, chunk, ...args);
  };
}
