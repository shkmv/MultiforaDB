// Automatic journal retirement under sustained writes and an expiring transfer.
'use strict';
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { spawnSync } = require('child_process');
const { Cluster, Gate, BIN, sleep } = require('./cluster-lib');

const gate = new Gate('cluster-snapshot-retention');
const cl = new Cluster({ basePort: Number(process.env.RETENTION_PORT || 29700) });
const config = path.join(cl.dir, 'retention.conf');
fs.writeFileSync(config, [
  '--repl-journal-max 128m', '--repl-snapshot-threshold 3m',
  '--repl-snapshot-max 64m', '--repl-snapshot-idle-ms 5000',
  '--repl-snapshot-lifetime-ms 8000', '',
].join('\n'));
cl.extraArgs = ['--config', config, '--repl-snapshot-threshold', '2m'];
const cap = 128 * 1024 * 1024;
const rows = 128;
const payload = 16 * 1024;
let revision = 0;
let backpressure = 0;
const bases = Array.from({ length: 3 }, () => new Set());
const peak = { journal: 0, apparent: 0, allocated: 0, images: 0, generations: 0 };

function storage(i) {
  const root = cl.dbPath(i) + '.repl';
  const metadata = fs.readFileSync(path.join(root, 'member.meta'));
  const directory = metadata.length === 96 ?
    path.join(root, 'g-' + metadata.subarray(64, 80).toString('hex')) : root;
  const file = fs.openSync(path.join(directory, 'replication.journal'), 'r');
  const header = Buffer.alloc(96);
  try {
    fs.readSync(file, header, 0, 96, 0);
    const base = header.readUInt32LE(8) === 2 ? header.readBigUInt64LE(64) : 0n;
    return { root, directory, metadata, base, bytes: fs.fstatSync(file).size };
  } finally { fs.closeSync(file); }
}

function footprint(directory) {
  let apparent = 0;
  let allocated = 0;
  let images = 0;
  let generations = 0;
  for (const entry of fs.readdirSync(directory, { withFileTypes: true })) {
    const filename = path.join(directory, entry.name);
    try {
      if (entry.isDirectory()) {
        const nested = footprint(filename);
        apparent += nested.apparent;
        allocated += nested.allocated;
        images += nested.images;
        generations += nested.generations + Number(/^g-[0-9a-f]{32}$/.test(entry.name));
      } else {
        const stat = fs.statSync(filename);
        apparent += stat.size;
        allocated += stat.blocks * 512;
        images += Number(entry.name.endsWith('.mfs'));
      }
    } catch (error) { if (error.code !== 'ENOENT') throw error; }
  }
  return { apparent, allocated, images, generations };
}

function sample() {
  for (let i = 0; i < cl.size; i++) {
    if (!cl.procs[i]) continue;
    const state = storage(i);
    bases[i].add(String(state.base));
    peak.journal = Math.max(peak.journal, state.bytes);
    const disk = footprint(path.dirname(cl.dbPath(i)));
    peak.apparent = Math.max(peak.apparent, disk.apparent);
    peak.allocated = Math.max(peak.allocated, disk.allocated);
    peak.images = Math.max(peak.images, disk.images);
    peak.generations = Math.max(peak.generations, disk.generations);
  }
}

async function until(fn, label, timeout = 30000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    sample();
    if (await fn()) return;
    await sleep(30);
  }
  throw new Error(label);
}

async function rounds(client, count) {
  const docs = client.db('automatic').collection('docs');
  for (let i = 0; i < count; i++) {
    const next = revision + 1;
    const deadline = Date.now() + 30000;
    while (true) {
      try {
        await docs.updateMany({}, { $set: { revision: next } },
          { writeConcern: { w: 'majority', wtimeout: 5000 } });
        revision = next;
        break;
      } catch (error) {
        if (error.code !== 14031 || Date.now() >= deadline) throw error;
        backpressure++;
        await sleep(100);
      }
    }
    sample();
    await sleep(40);
  }
}

async function verify(i, label) {
  const client = await cl.direct(i);
  try {
    const docs = client.db('automatic').collection('docs');
    gate.ok(await docs.countDocuments({ revision }, { readPreference: 'secondaryPreferred' })
      === rows, `${label}: all acknowledged versions retained`);
    const indexes = await docs.listIndexes({ readPreference: 'secondaryPreferred' }).toArray();
    gate.ok(indexes.some((index) => index.name === 'key_idx'), `${label}: index retained`);
    gate.ok(storage(i).base > 0n, `${label}: nonzero durable journal base`);
    const images = fs.readdirSync(storage(i).directory).filter((name) => name.endsWith('.mfs'));
    gate.ok(images.length === 1, `${label}: one selected immutable image`, images);
  } finally { await client.close(); }
}

function invalid_options() {
  const db = path.join(cl.dir, 'invalid.log');
  const cases = [
    ['--repl-snapshot-threshold', '1023k'],
    ['--repl-snapshot-threshold', '18446744073709551615g'],
    ['--repl-snapshot-max', '0'],
    ['--repl-snapshot-max', '18446744073709551615'],
    ['--repl-snapshot-idle-ms', '999'],
    ['--repl-snapshot-idle-ms', '3600001'],
    ['--repl-snapshot-lifetime-ms', '999'],
    ['--repl-snapshot-lifetime-ms', '604800001'],
    ['--repl-snapshot-idle-ms', '5000', '--repl-snapshot-lifetime-ms', '4000'],
    ['--repl-journal-max', '18446744073709551615'],
    ['--repl-journal-max', '64m'],
  ];
  for (const args of cases) {
    const result = spawnSync(BIN, ['--db', db, ...args], { encoding: 'utf8', timeout: 5000 });
    gate.ok(result.status === 1 && !fs.existsSync(db) && !fs.existsSync(db + '.repl'),
      `invalid policy refused before storage: ${args.join(' ')}`, result.stderr);
  }
}

async function effective_options(i, threshold) {
  const client = await cl.direct(i);
  try {
    const reply = await client.db('admin').command({ getCmdLineOpts: 1 });
    const settings = reply.parsed.replication.multifora;
    gate.ok(settings.snapshotThresholdBytes === threshold,
      'CLI overrides config and reports the effective threshold', settings);
    gate.ok(settings.journalMaxBytes === cap &&
      settings.snapshotMaxBytes === 64 * 1024 * 1024,
      'configured journal/image byte bounds are reported', settings);
    gate.ok(settings.snapshotTransferIdleMS === 5000 &&
      settings.snapshotTransferLifetimeMS === 8000,
      'configured lease bounds are reported', settings);
  } finally { await client.close(); }
}

async function restart_running(indices) {
  await Promise.all(indices.map((i) => cl.kill(i)));
  await Promise.all(indices.map((i) => cl.start(i)));
  await cl.waitConverged();
  return cl.waitPrimary();
}

async function failpoint(i, mode) {
  const client = await cl.direct(i);
  try {
    await client.db('admin').command({ configureFailPoint: 'mfSnapshotPauseSend', mode });
  } finally { await client.close(); }
}

async function expired_transfer(target) {
  // Production automation above ran without a failpoint Registry. Enable only
  // the artificial network pause for this expiry/retirement-priority scenario.
  cl.extraArgs.push('--enable-test-commands');
  const running = [0, 1, 2].filter((i) => i !== target);
  const source = await restart_running(running);
  const client = await cl.client();
  const marker = cl.log(source).length;
  await failpoint(source, 'alwaysOn');
  await cl.start(target);
  await until(() => cl.log(source).slice(marker).includes(`paused for peer ${target}`),
    'source did not begin the lagging transfer');
  const pinned = storage(source).base;
  await rounds(client, 8);
  await until(() => storage(source).base !== pinned ||
    cl.log(source).slice(marker).includes('SnapshotTransferPinned'),
  'automatic compaction did not observe the source-tail lease');
  gate.ok(storage(source).base === pinned, 'active transfer pins its required tail');
  await until(() => storage(source).base > pinned,
    'expired/replaced transfer leases starved automatic retirement', 20000);
  gate.ok(storage(source).base > pinned,
    'expired lease cannot be immediately replaced to starve automatic retirement');
  gate.ok((await cl.status(source)).members[target].health === 1,
    'ordinary peer contact continues while new image leases are deferred');
  await failpoint(source, 'off');
  await cl.waitConverged(30000);
  gate.ok(true, 'behind-window member catches up after source expiry and retirement');
  await client.close();
}

async function disabled_and_tighter_limit() {
  cl.extraArgs.push('--repl-snapshot-threshold', '0');
  const source = await restart_running([0, 1, 2]);
  const before = [0, 1, 2].map((i) => storage(i).base);
  const client = await cl.client();
  await rounds(client, 5);
  await sleep(2500);
  gate.ok(before.every((base, i) => storage(i).base === base),
    'zero threshold disables automatic retirement on every member');
  await effective_options(source, 0);
  await client.close();
  await Promise.all([0, 1, 2].map((i) => cl.kill(i)));
  const files = ['member.meta', 'replication.journal', 'replication.state'];
  const state = storage(source);
  const digest = () => files.map((name) => crypto.createHash('sha256').update(fs.readFileSync(
    path.join(name === 'member.meta' ? state.root : state.directory, name))).digest('hex'));
  const hashes = digest();
  const result = spawnSync(BIN, ['--db', cl.dbPath(source), '--port', '29790',
    '--repl-set', cl.name, '--repl-host', cl.host(source), '--key-file', cl.keyFile,
    '--repl-snapshot-max', '1m'], { encoding: 'utf8', timeout: 10000 });
  gate.ok(result.status === 1 && hashes.every((hash, i) => digest()[i] === hash),
    'a tighter image limit refuses startup without resetting voter/history', result.stderr);
}

async function main() {
  try {
    invalid_options();
    await cl.startAll();
    const primary = await cl.initiate();
    const client = await cl.client();
    await effective_options(primary, 2 * 1024 * 1024);
    await gate.throws(() => client.db('admin').command({
      configureFailPoint: 'mfSnapshotNow', mode: { times: 1 },
    }), (error) => error.code === 59, 'automatic retirement needs no test commands');
    const docs = client.db('automatic').collection('docs');
    await docs.insertMany(Array.from({ length: rows }, (_, i) => ({
      _id: i, key: i % 7, revision, pad: 'x'.repeat(payload),
    })), { writeConcern: { w: 'majority' } });
    await docs.createIndex({ key: 1 }, { name: 'key_idx' });
    await cl.waitConverged();
    const target = (primary + 1) % 3;
    await cl.kill(target);
    await rounds(client, 132);
    await until(() => bases[primary].size >= 4, 'fewer than three automatic compaction cycles');
    gate.ok(true, 'repeated automatic compaction while a member is offline');
    gate.ok(rows * payload * revision > 2 * cap,
      'acknowledged update payload exceeds twice the configured journal cap');
    gate.ok(peak.journal <= cap, 'retained journal stays below its hard cap', peak);
    await client.close();
    await expired_transfer(target);
    for (let i = 0; i < 3; i++) await verify(i, `caught-up member ${i}`);
    const source = await restart_running([0, 1, 2]);
    const direct = await cl.direct(source);
    try { await direct.db('admin').command({ replSetStepDown: 30, force: true }); }
    finally { await direct.close(); }
    const elected = await cl.waitPrimary(20000, source);
    gate.ok(elected !== source, 'automatically compacted members elect a new primary');
    await cl.waitConverged();
    for (let i = 0; i < 3; i++) await verify(i, `restarted member ${i}`);
    await disabled_and_tighter_limit();
    gate.ok(peak.images <= 3 && peak.generations <= 2,
      'immutable images and storage generations remain bounded', peak);
    gate.ok([0, 1, 2].every((i) =>
      !cl.log(i).includes('compaction failed: ReplicationCompactionUnsupported')),
    'member writes do not repeatedly attempt the unsupported standalone rewrite');
    console.log('retention measurements: ' + JSON.stringify({
      ...peak, backpressure, rounds: revision, updatePayloadBytes: rows * payload * revision,
      observedBases: bases.map((set) => set.size),
    }));
  } catch (error) {
    gate.ok(false, 'retention scenarios completed', error.stack || String(error));
    for (let i = 0; i < 3; i++) console.log(`member ${i}:\n` +
      cl.log(i).split('\n').slice(-25).join('\n'));
  } finally { await cl.close(); }
  gate.done();
}
main().catch((error) => { console.error(error); process.exitCode = 1; });
