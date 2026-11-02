// Spawn and drive a MultiforaDB replica set for the P4 gates.
//
// Every member is a real server process on loopback with its own data
// directory under a fresh temporary root. `kill` is SIGKILL: the gates are
// about what survives a crash, so nothing here ever asks a member to shut
// down politely unless the test says `stop`.
'use strict';
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { MongoClient } = require('mongodb');

const net = require('net');
const { BSON } = require('mongodb');

const ROOT = path.resolve(__dirname, '..', '..');

/// One command over a fresh socket, as OP_MSG, with nothing added: no lsid,
/// no txnNumber, no read preference. The driver writes its own session fields
/// over a command's, which makes it unusable for asserting what a member does
/// with a particular session and transaction number.
function rawCommand(port, db, command, timeoutMs = 10000) {
  return new Promise((resolve, reject) => {
    const body = BSON.serialize({ ...command, $db: db });
    const header = Buffer.alloc(21);
    header.writeInt32LE(21 + body.length, 0);
    header.writeInt32LE(1, 4);
    header.writeInt32LE(0, 8);
    header.writeInt32LE(2013, 12);
    header.writeUInt32LE(0, 16);
    header.writeUInt8(0, 20);
    const sock = net.connect(port, '127.0.0.1');
    let buf = Buffer.alloc(0);
    const timer = setTimeout(() => { sock.destroy(); reject(new Error('raw command timed out')); }, timeoutMs);
    sock.on('connect', () => sock.write(Buffer.concat([header, body])));
    sock.on('data', (d) => {
      buf = Buffer.concat([buf, d]);
      if (buf.length >= 4 && buf.length >= buf.readInt32LE(0)) {
        clearTimeout(timer);
        sock.end();
        const reply = BSON.deserialize(buf.subarray(21, buf.readInt32LE(0)), { promoteLongs: false });
        if (reply.ok !== 1) {
          const e = new Error(reply.errmsg || 'command failed');
          Object.assign(e, { code: reply.code, codeName: reply.codeName, errorLabels: reply.errorLabels, result: reply });
          reject(e);
        } else resolve(reply);
      }
    });
    sock.on('error', (e) => { clearTimeout(timer); reject(e); });
  });
}
// A set started with --auth makes its first login with these (`--bootstrap-user`):
// there is no unauthenticated replSetInitiate or createUser.
const BOOTSTRAP_USER = 'mfdb_bootstrap';
const BOOTSTRAP_PASSWORD = 'local_bootstrap_password';
const BIN = process.env.MULTIFORADB_BIN || path.join(ROOT, 'zig-out', 'bin', 'multiforadb');

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Every member any Cluster started, so a gate that dies on an exception
// cannot leave servers holding the next run's ports.
const live = new Set();
process.on('exit', () => { for (const p of live) { try { p.kill('SIGKILL'); } catch (_) { /* gone */ } } });

class Cluster {
  constructor({ size = 3, basePort = 28200, name = 'rs0', electionTimeoutMs = 1000, heartbeatMs = 200, extraArgs = [] } = {}) {
    this.size = size;
    this.name = name;
    this.ports = Array.from({ length: size }, (_, i) => basePort + i);
    this.dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mfdb-cluster-'));
    this.keyFile = path.join(this.dir, 'key');
    fs.writeFileSync(this.keyFile, 'clusterkey' + Math.random().toString(36).slice(2) + 'abcdef\n', { mode: 0o600 });
    this.procs = new Array(size).fill(null);
    this.logs = this.ports.map((p) => path.join(this.dir, `member-${p}.log`));
    this.electionTimeoutMs = electionTimeoutMs;
    this.heartbeatMs = heartbeatMs;
    this.extraArgs = extraArgs;
    this.clients = [];
    // `user:password@` for a set started with --auth, once a user exists.
    // Until then a set with --auth logs in as its --bootstrap-user.
    this.credentials = '';
  }

  auth() { return this.extraArgs.includes('--auth'); }
  creds() { return this.credentials || (this.auth() ? `${BOOTSTRAP_USER}:${BOOTSTRAP_PASSWORD}@` : ''); }

  host(i) { return `127.0.0.1:${this.ports[i]}`; }
  raw(i, db, command) { return rawCommand(this.ports[i], db, command); }
  dbPath(i) { return path.join(this.dir, `m${i}`, 'db.log'); }

  start(i) {
    fs.mkdirSync(path.dirname(this.dbPath(i)), { recursive: true });
    const out = fs.openSync(this.logs[i], 'a');
    const args = ['--port', String(this.ports[i]), '--db', this.dbPath(i), '--repl-set', this.name,
      '--key-file', this.keyFile, '--ttl-sweep-secs', '1', ...this.extraArgs,
      ...(this.auth() ? ['--bootstrap-user', BOOTSTRAP_USER] : [])];
    const child = spawn(BIN, args, {
      stdio: ['ignore', out, out],
      env: { ...process.env, MULTIFORADB_BOOTSTRAP_PASSWORD: BOOTSTRAP_PASSWORD },
    });
    this.procs[i] = child;
    live.add(child);
    child.on('exit', () => { live.delete(child); if (this.procs[i] === child) this.procs[i] = null; });
    return this.waitListening(i);
  }

  async waitListening(i) {
    for (let t = 0; t < 100; t++) {
      try {
        const c = await this.direct(i, 500);
        await c.db('admin').command({ ping: 1 });
        await c.close();
        return;
      } catch (_) { await sleep(50); }
    }
    throw new Error(`member ${i} did not start; log:\n${this.log(i)}`);
  }

  kill(i) {
    const p = this.procs[i];
    if (!p) return Promise.resolve();
    this.procs[i] = null;
    return new Promise((resolve) => { p.once('exit', resolve); p.kill('SIGKILL'); });
  }

  stop(i) {
    const p = this.procs[i];
    if (!p) return Promise.resolve();
    this.procs[i] = null;
    return new Promise((resolve) => { p.once('exit', resolve); p.kill('SIGTERM'); });
  }

  /// SIGSTOP/SIGCONT: a member that is alive but silent, which is how a
  /// partition looks from the other side.
  pause(i) { this.procs[i]?.kill('SIGSTOP'); }
  resume(i) { this.procs[i]?.kill('SIGCONT'); }

  log(i) { try { return fs.readFileSync(this.logs[i], 'utf8'); } catch (_) { return ''; } }

  async startAll() { await Promise.all(this.ports.map((_, i) => this.start(i))); }

  async direct(i, timeout = 5000) {
    const c = new MongoClient(`mongodb://${this.creds()}${this.host(i)}/?directConnection=true&authSource=admin`, {
      serverSelectionTimeoutMS: timeout, connectTimeoutMS: timeout,
    });
    await c.connect();
    return c;
  }

  async client(opts = {}) {
    const hosts = this.ports.map((_, i) => this.host(i)).join(',');
    const c = new MongoClient(`mongodb://${this.creds()}${hosts}/?replicaSet=${this.name}&authSource=admin`, {
      serverSelectionTimeoutMS: 15000, heartbeatFrequencyMS: 500, ...opts,
    });
    await c.connect();
    this.clients.push(c);
    return c;
  }

  config(members = this.size) {
    return {
      _id: this.name,
      version: 1,
      members: Array.from({ length: members }, (_, i) => ({ _id: i, host: this.host(i) })),
      settings: { electionTimeoutMillis: this.electionTimeoutMs, heartbeatIntervalMillis: this.heartbeatMs },
    };
  }

  async initiate(on = 0) {
    const c = await this.direct(on);
    try { await c.db('admin').command({ replSetInitiate: this.config() }); } finally { await c.close(); }
    return this.waitPrimary();
  }

  async status(i) {
    const c = await this.direct(i, 1000);
    try { return await c.db('admin').command({ replSetGetStatus: 1 }); } finally { await c.close(); }
  }

  async hello(i) {
    const c = await this.direct(i, 1000);
    try { return await c.db('admin').command({ hello: 1 }); } finally { await c.close(); }
  }

  /// The index of the member that reports itself writable, waiting for one.
  async waitPrimary(timeoutMs = 20000, except = -1) {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      for (let i = 0; i < this.size; i++) {
        if (!this.procs[i] || i === except) continue;
        try {
          const h = await this.hello(i);
          if (h.isWritablePrimary) return i;
        } catch (_) { /* down or busy */ }
      }
      await sleep(100);
    }
    throw new Error('no primary within ' + timeoutMs + ' ms');
  }

  /// Wait until every running member reports `state` (2 = SECONDARY) for itself
  /// or is the primary, and all have applied the same index.
  async waitConverged(timeoutMs = 20000) {
    const deadline = Date.now() + timeoutMs;
    let last = '';
    while (Date.now() < deadline) {
      try {
        const views = [];
        for (let i = 0; i < this.size; i++) {
          if (!this.procs[i]) continue;
          views.push(await this.status(i));
        }
        const states = views.map((v) => v.myState);
        const applied = views.map((v) => String(v.optimes.appliedOpTime.ts));
        last = JSON.stringify({ states, applied });
        if (states.every((s) => s === 1 || s === 2) && states.filter((s) => s === 1).length === 1 &&
            applied.every((a) => a === applied[0])) return;
      } catch (_) { /* a member is mid-transition */ }
      await sleep(100);
    }
    throw new Error('members did not converge: ' + last);
  }

  async close() {
    for (const c of this.clients) await c.close().catch(() => {});
    await Promise.all(this.procs.map((_, i) => this.kill(i)));
    if (!process.env.KEEP_CLUSTER) fs.rmSync(this.dir, { recursive: true, force: true });
  }
}

/// A tiny check counter shared by the gates: prints one line per check and
/// a summary, and exits non-zero on any failure.
class Gate {
  constructor(name) { this.name = name; this.pass = 0; this.fail = 0; }
  ok(cond, what, detail) {
    if (cond) { this.pass++; console.log(`  ok   ${what}`); } else {
      this.fail++; console.log(`  FAIL ${what}${detail !== undefined ? ' -- ' + (typeof detail === 'string' ? detail : JSON.stringify(detail)) : ''}`);
    }
  }
  async throws(fn, pred, what) {
    try { await fn(); this.ok(false, what, 'no error'); } catch (e) { this.ok(pred(e), what, e && (e.code + ' ' + e.message)); }
  }
  done() {
    console.log(`${this.name}: ${this.pass} pass / ${this.fail} fail`);
    process.exitCode = this.fail === 0 ? 0 : 1;
  }
}

module.exports = { Cluster, Gate, sleep, BIN, rawCommand };
