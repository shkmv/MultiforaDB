// Live member snapshot gate. Automatic retention and snapshot transfer have
// separate gates: this drives the real serialized worker with a test failpoint.
'use strict';
const fs = require('fs');
const crypto = require('crypto');
const { MongoClient, Binary, Long } = require('mongodb');
const { Cluster, Gate, sleep } = require('./cluster-lib');

const gate = new Gate('cluster-snapshot');
let cl = new Cluster({
  size: 3,
  basePort: Number(process.env.SNAPSHOT_PORT || 29300),
  extraArgs: ['--enable-test-commands', '--repl-journal-max', '134217728'],
});

function journal(i) {
  const filename = cl.dbPath(i) + '.repl/replication.journal';
  const fd = fs.openSync(filename, 'r');
  try {
    const bytes = Buffer.alloc(96);
    const length = fs.readSync(fd, bytes, 0, bytes.length, 0);
    if (length < 64 || bytes.subarray(0, 8).toString() !== 'MFREPL01') {
      throw new Error('invalid journal header');
    }
    if (bytes.readUInt32LE(8) === 1) return { base: 0n };
    if (length < 96 || bytes.readUInt32LE(8) !== 2) throw new Error('invalid based journal');
    return {
      base: bytes.readBigUInt64LE(64),
      term: bytes.readBigUInt64LE(72),
      checksum: bytes.readBigUInt64LE(80),
    };
  } finally { fs.closeSync(fd); }
}

function voter(i) {
  const bytes = fs.readFileSync(cl.dbPath(i) + '.repl/replication.state');
  return { term_vote: bytes.subarray(56, 80).toString('hex'), commit: bytes.readBigUInt64LE(80) };
}

// Read only entry headers/footers on the owned test database. Capture one
// complete tail target before waiting for nomination, so the image must cover
// the fixtures instead of merely a very early config-only commit.
function tail_index(i) {
  const fd = fs.openSync(cl.dbPath(i) + '.repl/replication.journal', 'r');
  try {
    const header = Buffer.alloc(96);
    fs.readSync(fd, header, 0, header.length, 0);
    const based = header.readUInt32LE(8) === 2;
    let index = based ? header.readBigUInt64LE(64) : 0n;
    let offset = based ? 96 : 64;
    const end = fs.fstatSync(fd).size;
    const entry = Buffer.alloc(64);
    const footer = Buffer.alloc(16);
    while (offset + 80 <= end) {
      if (fs.readSync(fd, entry, 0, 64, offset) !== 64) break;
      const length = entry.readUInt32LE(8);
      if (offset + length + 80 > end) break;
      if (fs.readSync(fd, footer, 0, 16, offset + 64 + length) !== 16 ||
          footer.subarray(8).toString() !== 'MFDONE01') break;
      index = entry.readBigUInt64LE(16);
      offset += length + 80;
    }
    return index;
  } finally { fs.closeSync(fd); }
}

async function until(fn, message, timeout = 30000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    if (await fn()) return;
    await sleep(50);
  }
  throw new Error(message);
}

async function compact(i, cycle) {
  const old = journal(i).base;
  const target = tail_index(i);
  await until(() => voter(i).commit >= target && voter(i).commit > old,
    `member ${i}: commit did not cover the captured fixture tail`);
  const before = voter(i);
  const client = await cl.direct(i);
  try {
    await client.db('admin').command({ configureFailPoint: 'mfSnapshotNow', mode: { times: 1 } });
  } finally { await client.close(); }
  await until(() => journal(i).base > old, `member ${i}: snapshot did not install`);
  await until(() => cl.log(i).includes(
    `replication snapshot installed at index ${journal(i).base}`),
    `member ${i}: snapshot job did not finish`);
  const after = voter(i);
  gate.ok(after.term_vote === before.term_vote, `cycle ${cycle} member ${i}: term/vote unchanged`);
  gate.ok(journal(i).base <= after.commit, `cycle ${cycle} member ${i}: base is protected`);
  const archives = fs.readdirSync(cl.dbPath(i) + '.repl')
    .filter((n) => /^snapshot-.*\.mfs$/.test(n));
  gate.ok(archives.length === 1,
    `cycle ${cycle} member ${i}: obsolete archive names retired`, archives);
}

async function seed_fixture() {
  await cl.startAll();
  await cl.initiate();
  const client = await cl.client();
  const database = client.db('snapshot');
  const docs = database.collection('docs');
  await docs.insertMany(Array.from({ length: 64 }, (_, i) => ({ _id: i, v: i % 7 })),
    { writeConcern: { w: 'majority' } });
  await docs.createIndex({ v: 1 }, { name: 'v_idx' });
  await docs.insertOne({ _id: 'retry', n: 0 }, { writeConcern: { w: 'majority' } });
  await client.db('admin').command({ createUser: 'snapshotReader', pwd: 'snapshot-password',
    roles: [{ role: 'read', db: 'snapshot' }], writeConcern: { w: 'majority' } });
  const retry_id = { id: new Binary(crypto.randomBytes(16), 4) };
  const retry = { findAndModify: 'docs', query: { _id: 'retry' }, update: { $inc: { n: 1 } },
    new: true, lsid: retry_id, txnNumber: Long.fromNumber(77), stmtId: 3,
    writeConcern: { w: 'majority' } };
  const primary = await cl.waitPrimary();
  const first_reply = await cl.raw(primary, 'snapshot', retry);
  gate.ok(first_reply.value.n === 1, 'original retry statement executed once');
  const tx_id = { id: new Binary(crypto.randomBytes(16), 4) };
  await cl.raw(primary, 'snapshot', { insert: 'docs', documents: [{ _id: 'tx-a' }, { _id: 'tx-b' }],
    lsid: tx_id, txnNumber: Long.fromNumber(44), startTransaction: true, autocommit: false });
  const commit = { commitTransaction: 1, lsid: tx_id, txnNumber: Long.fromNumber(44),
    autocommit: false, writeConcern: { w: 'majority' } };
  await cl.raw(primary, 'admin', commit);
  await cl.waitConverged();
  return { database, docs, retry, commit };
}

async function compact_cycles({ database, docs }) {
  for (let cycle = 1; cycle <= 3; cycle++) {
    await docs.insertOne({ _id: 'cycle-' + cycle }, { writeConcern: { w: 'majority' } });
    await cl.waitConverged();
    let stop = false;
    let writes = 0;
    const writer = (async () => {
      while (!stop) {
        await database.collection('counter').updateOne({ _id: 1 }, { $inc: { n: 1 } },
          { upsert: true, writeConcern: { w: 'majority' } });
        writes++;
        await sleep(5);
      }
    })();
    try { for (let i = 0; i < cl.size; i++) await compact(i, cycle); }
    finally { stop = true; await writer; }
    gate.ok(writes > 0, `cycle ${cycle}: writes continued during snapshot jobs`, writes);
    await cl.waitConverged();
  }
}

function reader_client(primary) {
  const address = 'mongodb://snapshotReader:snapshot-password@' + cl.host(primary);
  return new MongoClient(address + '/?directConnection=true&authSource=admin');
}

async function restart_and_verify({ retry, commit }) {
  await Promise.all(cl.procs.map((_, i) => cl.kill(i)));
  await cl.startAll();
  const primary = await cl.waitPrimary();
  await cl.waitConverged();
  const restored = await cl.client();
  const restored_docs = restored.db('snapshot').collection('docs');
  gate.ok(await restored_docs.countDocuments() === 70,
    'full based-journal restart retains all documents');
  gate.ok((await restored.db('snapshot').listCollections().toArray())
    .some((c) => c.name === 'docs'),
    'collection catalog survives repeated compaction and restart');
  gate.ok((await restored_docs.listIndexes().toArray()).some((i) => i.name === 'v_idx'),
    'index survives');
  const replay = await cl.raw(primary, 'snapshot', retry);
  gate.ok(replay.value.n === 1 && (await restored_docs.findOne({ _id: 'retry' })).n === 1,
    'retry after restart returns its original reply without reexecution');
  const committed = await cl.raw(primary, 'admin', commit);
  const tx_count = await restored_docs.countDocuments({ _id: { $in: ['tx-a', 'tx-b'] } });
  gate.ok(committed.ok === 1 && tx_count === 2,
    'committed transaction reply survives restart');
  const authenticated = reader_client(primary);
  try {
    await authenticated.connect();
    gate.ok(await authenticated.db('snapshot').collection('docs').countDocuments() === 70,
      'snapshot credentials authenticate after restart');
  } finally { await authenticated.close(); }
  return primary;
}

async function verify_failover(primary) {
  await cl.kill(primary);
  const next = await cl.waitPrimary(20000, primary);
  gate.ok(next !== primary, 'a based member wins failover');
  const failed_over = await cl.client();
  await failed_over.db('snapshot').collection('docs').insertOne({ _id: 'after-failover' },
    { writeConcern: { w: 'majority' } });
  await cl.start(primary);
  await cl.waitConverged();
  gate.ok(await failed_over.db('snapshot').collection('docs').countDocuments() === 71,
    'based members catch up after failover');
}

async function verify_rollback() {
  const failed_over = await cl.client();
  // The losing suffix is above every retained base. Rebuild must use the
  // committed image plus the winning tail, without asking for retired entry 1.
  const losing_primary = await cl.waitPrimary();
  for (let i = 0; i < cl.size; i++) if (i !== losing_primary) {
    const held = await cl.direct(i);
    try {
      await held.db('admin').command({ configureFailPoint: 'stopReplProducer', mode: 'alwaysOn' });
    }
    finally { await held.close(); }
  }
  await cl.raw(losing_primary, 'snapshot', { insert: 'docs', documents: [{ _id: 'losing' }],
    writeConcern: { w: 1 } });
  await failed_over.db('snapshot').collection('docs').createIndex({ lost: 1 }, { commitQuorum: 0 });
  await cl.kill(losing_primary);
  for (let i = 0; i < cl.size; i++) if (i !== losing_primary) {
    const held = await cl.direct(i);
    try { await held.db('admin').command({ configureFailPoint: 'stopReplProducer', mode: 'off' }); }
    finally { await held.close(); }
  }
  await cl.waitPrimary(20000, losing_primary);
  await failed_over.db('snapshot').collection('docs').insertOne({ _id: 'winning' },
    { writeConcern: { w: 'majority' } });
  await cl.start(losing_primary);
  await cl.waitConverged(30000);
  for (let i = 0; i < cl.size; i++) {
    const direct = await cl.direct(i);
    try {
      const collection = direct.db('snapshot').collection('docs');
      const values = await collection.find({ _id: { $in: ['losing', 'winning'] } },
        { readPreference: 'secondaryPreferred', readConcern: { level: 'majority' } }).toArray();
      gate.ok(values.length === 1 && values[0]._id === 'winning',
        `based member ${i}: losing branch removed and majority read agrees`);
      const indexes = await collection.listIndexes({ readPreference: 'secondaryPreferred' })
        .toArray();
      gate.ok(!indexes.some((index) => index.name === 'lost_1'),
        `based member ${i}: losing index removed`);
    } finally { await direct.close(); }
  }
  gate.ok(cl.log(losing_primary).includes('rollback complete'),
    'based member completed a live rollback rebuild');
}

async function verify_authorization() {
  await cl.close();
  cl = new Cluster({ size: 1, basePort: Number(process.env.SNAPSHOT_PORT || 29300) + 20,
    extraArgs: ['--enable-test-commands', '--auth', '--repl-journal-max', '134217728'] });
  await cl.startAll();
  await cl.initiate();
  const bootstrap = await cl.direct(0);
  try {
    await bootstrap.db('admin').command({ createUser: 'root', pwd: 'pw', roles: ['root'],
      writeConcern: { w: 'majority' } });
  } finally { await bootstrap.close(); }
  cl.credentials = 'root:pw@';
  const root = await cl.client();
  await root.db('snapshot').collection('docs').insertOne({ _id: 'protected' },
    { writeConcern: { w: 'majority' } });
  await root.db('admin').command({ createUser: 'snapshotReader', pwd: 'snapshot-password',
    roles: [{ role: 'read', db: 'snapshot' }], writeConcern: { w: 'majority' } });
  await compact(0, 'auth');
  await cl.kill(0);
  await cl.start(0);
  await cl.waitPrimary();
  const reader = reader_client(0);
  try {
    await reader.connect();
    gate.ok(await reader.db('snapshot').collection('docs').countDocuments() === 1,
      'auth-required snapshot restores the read grant');
    await gate.throws(() => reader.db('snapshot').collection('docs')
      .insertOne({ _id: 'forbidden' }),
      (error) => error.code === 13, 'auth-required snapshot preserves write refusal');
  } finally { await reader.close(); }
}

async function verify_crash_recovery() {
  for (const [name, phase] of [
    ['mfSnapshotPauseArchive', 'archive_durable'],
    ['mfSnapshotPauseJournalRename', 'journal_installed'],
    ['mfSnapshotPauseJournalDurable', 'journal_durable'],
  ]) {
    const owner = await cl.client();
    await owner.db('snapshot').collection('docs').insertOne({ _id: 'crash-' + phase },
      { writeConcern: { w: 'majority' } });
    const old_base = journal(0).base;
    const target = tail_index(0);
    await until(() => voter(0).commit >= target, 'crash fixture commit did not persist');
    const state_path = cl.dbPath(0) + '.repl/replication.state';
    const state_before = fs.readFileSync(state_path);
    const start_log = cl.log(0).length;
    const control = await cl.direct(0);
    try {
      await control.db('admin').command({ configureFailPoint: name, mode: 'alwaysOn' });
      await control.db('admin').command({
        configureFailPoint: 'mfSnapshotNow', mode: { times: 1 },
      });
    } finally { await control.close(); }
    await until(() => cl.log(0).slice(start_log).includes(
      `replication snapshot paused at ${phase}`),
      `member never reached ${phase}`);
    await cl.kill(0);
    gate.ok(fs.readFileSync(state_path).equals(state_before),
      `${phase}: publication kept voter/commit bytes`);
    const observed = journal(0).base;
    gate.ok(phase === 'archive_durable' ? observed === old_base : observed >= target,
      `${phase}: active journal names the expected generation`);
    await cl.start(0);
    await cl.waitPrimary();
    const recovered = await cl.client();
    const count = await recovered.db('snapshot').collection('docs')
      .countDocuments({ _id: 'crash-' + phase });
    gate.ok(count === 1,
      `${phase}: acknowledged document survives member SIGKILL`);
    await recovered.db('snapshot').collection('afterCrash').insertOne({ _id: phase },
      { writeConcern: { w: 'majority' } });
  }
}

async function main() {
  const fixture = await seed_fixture();
  await compact_cycles(fixture);
  const primary = await restart_and_verify(fixture);
  await verify_failover(primary);
  await verify_rollback();
  await verify_authorization();
  await verify_crash_recovery();
}

const timer = setTimeout(() => {
  console.error('cluster-snapshot exceeded 300 seconds');
  process.exit(1);
}, 300000);
main().catch((error) => {
  gate.ok(false, 'snapshot lifecycle completed', error.stack || String(error));
  for (let i = 0; i < cl.size; i++) {
    console.error(`member ${i}:\n${cl.log(i).split('\n').slice(-25).join('\n')}`);
  }
}).finally(async () => {
  clearTimeout(timer);
  await cl.close();
  gate.done();
});
