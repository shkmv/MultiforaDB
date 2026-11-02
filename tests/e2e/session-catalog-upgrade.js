// Native catalog v3 -> v4 without rebuilding from the retained journal.
// Requires an older, explicitly supplied v3-producing binary; owns its fixture.
'use strict';
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { spawn } = require('child_process');
const { MongoClient, Binary, Long } = require('mongodb');
const { Gate, rawCommand, sleep } = require('./cluster-lib');
const root = path.resolve(__dirname, '../..');
const option = (name) => process.argv[process.argv.indexOf(name) + 1];
if (!process.argv.includes('--old-bin') || !process.argv.includes('--new-bin')) {
  throw new Error('usage: node session-catalog-upgrade.js --old-bin V3 --new-bin V4');
}
const old_binary = path.resolve(option('--old-bin'));
const new_binary = path.resolve(option('--new-bin'));
const port = Number(process.env.CATALOG_UPGRADE_PORT || 30350);
const folder = fs.mkdtempSync(path.join(root, '.zig-cache/tmp/session-catalog-upgrade-'));
const database = path.join(folder, 'db.log');
const key = path.join(folder, 'key');
fs.writeFileSync(key, crypto.randomBytes(48).toString('base64') + '\n', { mode: 0o600 });
const gate = new Gate('session-catalog-upgrade');
const owned = new Set();
let server, launches = 0;
process.on('exit', () => { for (const child of owned) child.kill('SIGKILL'); });

async function until(check, message) {
  const deadline = Date.now() + 20000;
  while (Date.now() < deadline) { if (await check()) return; await sleep(50); }
  throw new Error(message);
}

async function bounded_exit(current) {
  let timer;
  try {
    return await Promise.race([current.closed, new Promise((_, reject) => {
      timer = setTimeout(() => {
        current.child.kill('SIGKILL');
        reject(new Error('owned server did not exit within 20 seconds'));
      }, 20000);
    })]);
  } finally { clearTimeout(timer); }
}

async function start(binary, auth = false) {
  const log = path.join(folder, `server-${launches++}.txt`);
  const fd = fs.openSync(log, 'w');
  const child = spawn(binary, ['--port', String(port), '--db', database,
    '--repl-set', 'compat', '--key-file', key, '--repl-host', `127.0.0.1:${port}`,
    '--repl-snapshot-threshold', '0', '--ttl-sweep-secs', '0', ...(auth ? ['--auth'] : [])],
  { cwd: root, stdio: ['ignore', fd, fd] });
  fs.closeSync(fd);
  owned.add(child);
  let error;
  child.on('error', (cause) => { error = cause; });
  child.once('exit', () => owned.delete(child));
  const closed = new Promise((resolve) => child.once('exit', (code, signal) => resolve({ code, signal })));
  server = { child, closed, log };
  await until(async () => {
    if (error || child.exitCode !== null || child.signalCode !== null) {
      throw error || new Error('owned server exited: ' + fs.readFileSync(log, 'utf8'));
    }
    return fs.readFileSync(log, 'utf8').includes(`listening on 127.0.0.1:${port}`);
  }, 'server did not start');
}

async function stop() {
  if (!server) return;
  const current = server;
  current.child.kill('SIGTERM');
  const result = await bounded_exit(current);
  server = null;
  if (result.code !== 0) throw new Error('server did not stop cleanly: ' + JSON.stringify(result));
}

function client(auth = false) {
  return new MongoClient(`mongodb://${auth ? 'reader:catalog-pass@' : ''}127.0.0.1:${port}/` +
    '?directConnection=true&authSource=admin', { timeoutMS: 5000, serverSelectionTimeoutMS: 5000 });
}

// Quiescent, clean fixture only. The servers independently validate watermark
// and catalog checksums on reopen; this inspects the version they actually wrote.
function catalog_version() {
  const fd = fs.openSync(database + '.data', 'r');
  try {
    const slots = [1, 2].map((page) => {
      const bytes = Buffer.alloc(4096);
      if (fs.readSync(fd, bytes, 0, bytes.length, page * 4096) !== bytes.length) {
        throw new Error('short watermark');
      }
      return { generation: bytes.readBigUInt64LE(0), page: bytes.readBigUInt64LE(32) };
    }).filter((slot) => slot.generation > 0n);
    slots.sort((a, b) => a.generation > b.generation ? -1 : 1);
    if (!slots.length) throw new Error('fixture has no checkpoint');
    const header = Buffer.alloc(8);
    fs.readSync(fd, header, 0, 8, Number(slots[0].page) * 4096);
    if (header.readUInt32LE(0) !== 0x4d464354) throw new Error('invalid catalog magic');
    return header.readUInt32LE(4);
  } finally { fs.closeSync(fd); }
}

async function seed() {
  const c = client();
  try {
    await c.connect();
    await c.db('admin').command({ replSetInitiate: { _id: 'compat', members: [
      { _id: 0, host: `127.0.0.1:${port}` },
    ] } });
    await until(async () => (await c.db('admin').command({ hello: 1 })).isWritablePrimary,
      'old server did not become primary');
    await c.db('catalog').collection('docs').insertOne({ _id: 'counter', n: 0 });
    await c.db('catalog').collection('docs').createIndex({ n: 1 }, { name: 'n_idx' });
    await c.db('admin').command({ createUser: 'reader', pwd: 'catalog-pass',
      roles: [{ role: 'read', db: 'catalog' }] });
    const retry = { findAndModify: 'docs', query: { _id: 'counter' }, new: true,
      update: { $inc: { n: 1 } }, lsid: { id: new Binary(crypto.randomBytes(16), 4) },
      txnNumber: Long.fromNumber(7), stmtId: 0, writeConcern: { w: 'majority' } };
    const first = await rawCommand(port, 'catalog', retry);
    gate.ok(first.value.n === 1, 'old binary executes the original retry once');
    const intent = { lsid: { id: new Binary(crypto.randomBytes(16), 4) },
      txnNumber: Long.fromNumber(99), autocommit: false };
    await rawCommand(port, 'catalog', { find: 'docs', filter: { _id: 'counter' },
      startTransaction: true, ...intent });
    await rawCommand(port, 'admin', { abortTransaction: 1, ...intent });
    return { retry, value: first.value };
  } finally { await c.close(); }
}

async function verify(fixture) {
  const c = client();
  try {
    await c.connect();
    await until(async () => (await c.db('admin').command({ hello: 1 })).isWritablePrimary,
      'new server did not become primary');
    const reply = await rawCommand(port, 'catalog', fixture.retry);
    gate.ok(JSON.stringify(reply.value) === JSON.stringify(fixture.value), 'old exact retry reply retained');
    gate.ok((await c.db('catalog').collection('docs').findOne({ _id: 'counter' })).n === 1,
      'retry did not execute a second time');
    gate.ok((await c.db('catalog').collection('docs').listIndexes().toArray())
      .some((index) => index.name === 'n_idx'), 'old index retained');
  } finally { await c.close(); }
}

async function verify_auth() {
  const c = client(true);
  try {
    await c.connect();
    gate.ok((await c.db('catalog').collection('docs').findOne({ _id: 'counter' })).n === 1,
      'credential and read grant survive catalog v4 restart');
    await gate.throws(() => c.db('catalog').collection('docs').insertOne({ _id: 'forbidden' }),
      (error) => error.code === 13, 'read grant still refuses writes');
  } finally { await c.close(); }
}

async function main() {
  try {
    await start(old_binary);
    const fixture = await seed();
    await stop();
    gate.ok(catalog_version() === 3, 'old binary really wrote a native v3 checkpoint');
    const metadata = fs.readFileSync(database + '.repl/member.meta');
    if (process.argv.includes('--break-checkpoint')) fs.unlinkSync(database + '.data');
    await start(new_binary);
    await verify(fixture);
    gate.ok(fs.readFileSync(database + '.repl/member.meta').equals(metadata),
      'upgrade opened the native checkpoint without rebuilding its Engine generation');
    await stop();
    gate.ok(catalog_version() === 4, 'new binary really wrote a native v4 checkpoint');
    await start(new_binary, true);
    await verify_auth();
    await stop();
  } catch (error) { gate.ok(false, 'upgrade completed', error.stack || String(error)); }
  finally {
    if (server && owned.has(server.child)) { server.child.kill('SIGKILL'); await bounded_exit(server); }
    fs.rmSync(folder, { recursive: true, force: true });
  }
  gate.done();
}
main().catch((error) => { console.error(error); process.exitCode = 1; });
