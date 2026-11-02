'use strict';
const assert = require('assert/strict');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { inspect_member } = require('./snapshot-metrics');
const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mfdb-metrics-'));
const db = path.join(root, 'db.log');
let fd;
try {
  fs.mkdirSync(db + '.repl');
  fs.writeFileSync(db + '.repl/member.meta', Buffer.alloc(80));
  const header = Buffer.alloc(64);
  header.write('MFREPL01');
  header.writeUInt32LE(1, 8);
  fs.writeFileSync(db + '.repl/replication.journal', header);
  fs.writeFileSync(db, Buffer.alloc(4096));
  fs.linkSync(db, path.join(root, 'hardlink'));
  const sparse = fs.openSync(db + '.data', 'w');
  fs.ftruncateSync(sparse, 128 * 1024 * 1024);
  fs.closeSync(sparse);
  const pinned = path.join(root, 'deleted-tail');
  fs.writeFileSync(pinned, Buffer.alloc(8192));
  fd = fs.openSync(pinned, 'r');
  fs.unlinkSync(pinned);
  const value = inspect_member(db, null, process.pid);
  assert.equal(value.unlinked.bytes, 8192, 'unlinked open inode must be accounted');
  assert.equal(value.unlinked.files, 1);
  assert.equal(value.namespaceBytes - value.named.bytes, 4096,
    'a hardlink must not count the same inode twice');
  assert(value.classes.nativeData.allocated < value.classes.nativeData.bytes,
    'sparse apparent size must be separate from allocated blocks');
  assert.equal(value.total.bytes, value.named.bytes + 8192);
  assert.equal(value.process.running, true);
  assert(value.process.VmRSS > 0);
  console.log('SNAPSHOT_METRICS_OK: deleted inode, sparse allocation and hardlink accounting');
} finally {
  if (fd !== undefined) fs.closeSync(fd);
  fs.rmSync(root, { recursive: true, force: true });
}
