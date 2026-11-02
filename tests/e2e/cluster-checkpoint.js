// Native materialization WAL maintenance on every member, independently of TTL.
'use strict';
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { Binary, Long } = require('mongodb');
const binary_arg = process.argv.indexOf('--binary');
if (binary_arg !== -1) {
  if (!process.argv[binary_arg + 1]) throw new Error('--binary needs a path');
  process.env.MULTIFORADB_BIN = path.resolve(process.argv[binary_arg + 1]);
}
const { Cluster, Gate, sleep, BIN } = require('./cluster-lib');

const gate = new Gate('cluster-checkpoint');
const cl = new Cluster({
  basePort: Number(process.env.CHECKPOINT_PORT || 29800),
  extraArgs: ['--ttl-sweep-secs', '0', '--repl-journal-max', '256m',
    '--repl-snapshot-threshold', '8m'],
});
const rows = 128;
const rounds = Number(process.env.CHECKPOINT_ROUNDS || 80);
const wal_limit = 40 * 1024 * 1024;
const peak = Array.from({ length: 3 }, () => ({ wal: 0, data: 0, journal: 0,
  dataAllocated: 0, images: 0, temporary: 0, metadata: 0, allocated: 0 }));

function state(i) {
  const root = cl.dbPath(i) + '.repl';
  const metadata = fs.readFileSync(path.join(root, 'member.meta'));
  const directory = metadata.length === 96 ?
    path.join(root, 'g-' + metadata.subarray(64, 80).toString('hex')) : root;
  const file = fs.openSync(path.join(directory, 'replication.journal'), 'r');
  const header = Buffer.alloc(96);
  try {
    fs.readSync(file, header, 0, 96, 0);
    const base = header.readUInt32LE(8) === 2 ? header.readBigUInt64LE(64) : 0n;
    return { metadata, directory, base, journal: fs.fstatSync(file).size };
  } finally { fs.closeSync(file); }
}

function files(i) {
  const selected = state(i);
  const value = { wal: 0, data: 0, journal: selected.journal,
    dataAllocated: 0, images: 0, temporary: 0, metadata: 0, allocated: 0 };
  const stack = [path.dirname(cl.dbPath(i))];
  while (stack.length) {
    const directory = stack.pop();
    let entries;
    try { entries = fs.readdirSync(directory, { withFileTypes: true }); }
    catch (error) { if (error.code === 'ENOENT') continue; throw error; }
    for (const item of entries) {
      const filename = path.join(directory, item.name);
      try {
        if (item.isDirectory()) { stack.push(filename); continue; }
        const stat = fs.statSync(filename);
        value.allocated += stat.blocks * 512;
        if (filename === cl.dbPath(i)) value.wal += stat.size;
        else if (filename === cl.dbPath(i) + '.data') {
          value.data += stat.size;
          value.dataAllocated += stat.blocks * 512;
        }
        else if (filename === path.join(selected.directory, 'replication.journal')) continue;
        else if (item.name.endsWith('.mfs')) value.images += stat.size;
        else if (filename === path.join(selected.directory, 'replication.state') ||
          filename === path.join(cl.dbPath(i) + '.repl', 'member.meta')) value.metadata += stat.size;
        else value.temporary += stat.size;
      } catch (error) { if (error.code !== 'ENOENT') throw error; }
    }
  }
  return value;
}

function sample() {
  for (let i = 0; i < 3; i++) {
    const value = files(i);
    for (const name of Object.keys(value)) peak[i][name] = Math.max(peak[i][name], value[name]);
  }
}

function session(name) {
  return { id: new Binary(crypto.createHash('md5').update(name).digest(), 4) };
}

function maintenance(i) {
  return cl.log(i).split('\n').filter((line) =>
    /checkpoint|materialization|rebuild|snapshot job deferred/.test(line)).slice(-12);
}

async function seed(client, primary) {
  const docs = client.db('checkpoint').collection('docs');
  await docs.insertMany(Array.from({ length: rows }, (_, i) => ({
    _id: i, bucket: i % 7, revision: 0,
    pad: crypto.createHash('shake256', { outputLength: 12288 }).update(String(i)).digest('base64'),
  })), { writeConcern: { w: 'majority' } });
  await docs.createIndex({ bucket: 1 }, { name: 'bucket_idx' });
  await client.db('checkpoint').collection('retry').insertOne({ _id: 1, n: 0 });
  const retry = { findAndModify: 'retry', query: { _id: 1 }, update: { $inc: { n: 1 } },
    new: true, lsid: session('checkpoint-retry'), txnNumber: Long.fromNumber(11), stmtId: 3,
    writeConcern: { w: 'majority' } };
  gate.ok((await cl.raw(primary, 'checkpoint', retry)).value.n === 1, 'seed retry executes once');
  const transaction = session('checkpoint-transaction');
  await cl.raw(primary, 'checkpoint', { insert: 'committed', documents: [{ _id: 1 }],
    lsid: transaction, txnNumber: Long.fromNumber(42), startTransaction: true, autocommit: false });
  const commit = { commitTransaction: 1, lsid: transaction, txnNumber: Long.fromNumber(42),
    autocommit: false, writeConcern: { w: 'majority' } };
  await cl.raw(primary, 'admin', commit);
  await client.db('admin').command({ createUser: 'checkpointRoot', pwd: 'checkpoint-pass',
    roles: ['root'], writeConcern: { w: 'majority' } });
  await cl.waitConverged();
  return { retry, commit };
}

async function verify(i, label) {
  const client = await cl.direct(i);
  try {
    const db = client.db('checkpoint');
    gate.ok(await db.collection('docs').countDocuments({ revision: rounds },
      { readPreference: 'secondaryPreferred' }) === rows, `${label}: all latest documents retained`);
    const indexes = await db.collection('docs').listIndexes({
      readPreference: 'secondaryPreferred',
    }).toArray();
    gate.ok(indexes.some((value) => value.name === 'bucket_idx'), `${label}: index retained`);
    gate.ok(await db.collection('committed').countDocuments({},
      { readPreference: 'secondaryPreferred' }) === 1, `${label}: committed transaction retained`);
  } finally { await client.close(); }
}

async function restart(fixture) {
  const generations = [0, 1, 2].map((i) => state(i).metadata.subarray(48, 64).toString('hex'));
  await Promise.all([0, 1, 2].map((i) => cl.kill(i)));
  await cl.startAll();
  await cl.waitConverged();
  for (let i = 0; i < 3; i++) {
    gate.ok(state(i).metadata.subarray(48, 64).toString('hex') === generations[i],
      `member ${i}: restart preserves its Engine generation`, maintenance(i));
    await verify(i, `restarted ${i}`);
  }
  const primary = await cl.waitPrimary();
  gate.ok((await cl.raw(primary, 'checkpoint', fixture.retry)).value.n === 1,
    'retry after checkpoint/restart returns the original reply');
  gate.ok((await cl.raw(primary, 'admin', fixture.commit)).ok === 1,
    'committed transaction after checkpoint/restart returns its commit');
  await Promise.all([0, 1, 2].map((i) => cl.kill(i)));
  cl.extraArgs.push('--auth');
  cl.credentials = 'checkpointRoot:checkpoint-pass@';
  await cl.startAll();
  await cl.waitConverged();
  const root = await cl.client();
  gate.ok(await root.db('checkpoint').collection('docs').countDocuments({ revision: rounds })
    === rows, 'checkpointed credentials and root grant survive authenticated restart');
  await root.close();
}

async function main() {
  try {
    await cl.startAll();
    const primary = await cl.initiate();
    const client = await cl.client();
    const fixture = await seed(client, primary);
    const started = Date.now();
    const latency_ms = [];
    for (let revision = 1; revision <= rounds; revision++) {
      const at = process.hrtime.bigint();
      await client.db('checkpoint').collection('docs').updateMany({}, { $set: { revision } },
        { writeConcern: { w: 'majority', wtimeout: 5000 } });
      latency_ms.push(Number(process.hrtime.bigint() - at) / 1e6);
      sample();
      await sleep(10);
    }
    const write_ms = Date.now() - started;
    await cl.waitConverged();
    await sleep(2500);
    sample();
    const settled = [0, 1, 2].map((i) => files(i));
    gate.ok(rows * 16384 * rounds >= 160 * 1024 * 1024,
      'incompressible resolved update payload crosses five native checkpoint thresholds');
    for (let i = 0; i < 3; i++) {
      gate.ok(settled[i].wal <= wal_limit,
        `member ${i}: native WAL is bounded with TTL disabled`,
        { bytes: settled[i].wal, maintenance: maintenance(i) });
      gate.ok(state(i).base > 0n, `member ${i}: replication journal also retired a prefix`);
      await verify(i, `live ${i}`);
    }
    latency_ms.sort((a, b) => a - b);
    console.log('checkpoint measurements: ' + JSON.stringify({ primary, rounds,
      binarySha256: crypto.createHash('sha256').update(fs.readFileSync(BIN)).digest('hex'),
      updatePayloadBytes: rows * 16384 * rounds, elapsedMs: Date.now() - started,
      writeMs: write_ms, updateLatencyMs: { p50: latency_ms[Math.floor(rounds / 2)],
        p95: latency_ms[Math.floor(rounds * 0.95)], max: latency_ms[rounds - 1] }, peak, settled }));
    await client.close();
    await restart(fixture);
  } catch (error) {
    gate.ok(false, 'checkpoint scenarios completed', error.stack || String(error));
    for (let i = 0; i < 3; i++) console.log(`member ${i}:\n` +
      cl.log(i).split('\n').slice(-25).join('\n'));
  } finally { await cl.close(); }
  gate.done();
}
main().catch((error) => { console.error(error); process.exitCode = 1; });
