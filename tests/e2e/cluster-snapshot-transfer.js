// Snapshot-plus-tail initial sync over authenticated member RPCs.
'use strict';
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { MongoClient, Binary, Long } = require('mongodb');
const { Cluster, Gate, sleep } = require('./cluster-lib');

const gate = new Gate('cluster-snapshot-transfer');
const cl = new Cluster({
  basePort: Number(process.env.TRANSFER_PORT || 29600),
  extraArgs: ['--enable-test-commands', '--repl-journal-max', '134217728'],
});

function storage(i) {
  const root = cl.dbPath(i) + '.repl';
  const metadata = fs.readFileSync(path.join(root, 'member.meta'));
  const directory = metadata.length === 96 ?
    path.join(root, 'g-' + metadata.subarray(64, 80).toString('hex')) : root;
  return { root, directory, metadata };
}

function journal(i) {
  const bytes = fs.readFileSync(path.join(storage(i).directory, 'replication.journal'));
  const based = bytes.readUInt32LE(8) === 2;
  let index = based ? bytes.readBigUInt64LE(64) : 0n;
  const base = index;
  let offset = based ? 96 : 64;
  while (offset + 80 <= bytes.length) {
    const length = bytes.readUInt32LE(offset + 8);
    if (offset + 80 + length > bytes.length) break;
    if (bytes.subarray(offset + 72 + length, offset + 80 + length).toString() !== 'MFDONE01') {
      break;
    }
    index = bytes.readBigUInt64LE(offset + 16);
    offset += length + 80;
  }
  return { base, tail: index };
}

async function until(fn, message, timeout = 30000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    if (await fn()) return;
    await sleep(20);
  }
  throw new Error(message);
}

async function failpoint(i, name, mode) {
  const client = await cl.direct(i);
  try { await client.db('admin').command({ configureFailPoint: name, mode }); }
  finally { await client.close(); }
}

async function compact(i) {
  const before = journal(i).base;
  const target = journal(i).tail;
  await until(() => {
    const state = fs.readFileSync(path.join(storage(i).directory, 'replication.state'));
    return state.readBigUInt64LE(80) >= target;
  }, 'commit nomination did not cover the fixture');
  await failpoint(i, 'mfSnapshotNow', { times: 1 });
  await until(() => journal(i).base > before, 'snapshot did not publish');
  return journal(i).base;
}

function wipe(i) {
  for (const filename of [cl.dbPath(i), cl.dbPath(i) + '.data', cl.dbPath(i) + '.repl']) {
    fs.rmSync(filename, { recursive: true, force: true });
  }
}

async function seed() {
  await cl.startAll();
  const primary = await cl.initiate();
  const client = await cl.client();
  const docs = client.db('snapshot').collection('docs');
  await docs.insertMany(Array.from({ length: 192 }, (_, i) => ({
    _id: i, v: i % 7, pad: 'x'.repeat(8192),
  })), { writeConcern: { w: 'majority' } });
  await docs.createIndex({ v: 1 }, { name: 'v_idx' });
  await docs.insertOne({ _id: 'retry', n: 0 }, { writeConcern: { w: 'majority' } });
  const retry_id = { id: new Binary(crypto.randomBytes(16), 4) };
  const retry = { findAndModify: 'docs', query: { _id: 'retry' }, update: { $inc: { n: 1 } },
    new: true, lsid: retry_id, txnNumber: Long.fromNumber(77), stmtId: 3,
    writeConcern: { w: 'majority' } };
  gate.ok((await cl.raw(primary, 'snapshot', retry)).value.n === 1, 'retry executes once');
  const tx_id = { id: new Binary(crypto.randomBytes(16), 4) };
  await cl.raw(primary, 'snapshot', { insert: 'docs', documents: [{ _id: 'tx' }],
    lsid: tx_id, txnNumber: Long.fromNumber(44), startTransaction: true, autocommit: false });
  const commit = { commitTransaction: 1, lsid: tx_id, txnNumber: Long.fromNumber(44),
    autocommit: false, writeConcern: { w: 'majority' } };
  await cl.raw(primary, 'admin', commit);
  await client.db('admin').command({ createUser: 'snapshotAdmin', pwd: 'snapshot-admin-pass',
    roles: ['root'], writeConcern: { w: 'majority' } });
  await client.db('admin').command({ createUser: 'snapshotReader', pwd: 'snapshot-reader-pass',
    roles: [{ role: 'read', db: 'snapshot' }], writeConcern: { w: 'majority' } });
  await cl.waitConverged();
  return { primary, client, docs, retry, commit };
}

async function assert_rows(i, label) {
  const client = await cl.direct(i);
  try {
    const docs = client.db('snapshot').collection('docs');
    const count = await docs.countDocuments({}, { readPreference: 'secondaryPreferred' });
    gate.ok(count === 194, `${label}: all image documents and transaction survived`, count);
    const indexes = await docs.listIndexes({ readPreference: 'secondaryPreferred' }).toArray();
    gate.ok(indexes.some((index) => index.name === 'v_idx'), `${label}: index restored`);
    const counter = await client.db('snapshot').collection('counter').findOne({ _id: 1 },
      { readPreference: 'secondaryPreferred' });
    gate.ok(counter && counter.n > 0, `${label}: following tail applied`, counter);
  } finally { await client.close(); }
}

async function elect(i) {
  const primary = await cl.waitPrimary();
  for (let member = 0; member < cl.size; member++) {
    if (member !== i && member !== primary) {
      const client = await cl.direct(member);
      try { await client.db('admin').command({ replSetFreeze: 60 }); }
      finally { await client.close(); }
    }
  }
  const client = await cl.direct(primary);
  try { await client.db('admin').command({ replSetStepDown: 60, force: true }); }
  finally { await client.close(); }
  const elected = await cl.waitPrimary(20000, primary);
  gate.ok(elected === i, `received member ${i} wins election`, elected);
  return elected;
}

async function assert_history(i, fixture) {
  const retry = await cl.raw(i, 'snapshot', fixture.retry);
  gate.ok(retry.value.n === 1, 'received retry returns its original reply without reexecution');
  const committed = await cl.raw(i, 'admin', fixture.commit);
  gate.ok(committed.ok === 1, 'received committed transaction answers its original commit');
}

async function assert_peer_auth(primary) {
  for (const name of ['Begin', 'Chunk', 'Finish', 'Status']) {
    await gate.throws(() => cl.raw(primary, 'admin', {
      ['mfReplSnapshot' + name]: 1, setName: cl.name,
    }), (error) => error.code === 13, `${name}: ordinary clients cannot invoke image RPCs`);
  }
  const root = new MongoClient(`mongodb://snapshotAdmin:snapshot-admin-pass@` +
    `${cl.host(primary)}/?directConnection=true&authSource=admin`);
  try {
    await root.connect();
    await gate.throws(() => root.db('admin').command({ mfReplSnapshotStatus: 1, setName: cl.name }),
      (error) => error.code === 13, 'SCRAM root does not replace cluster-key authentication');
  } finally { await root.close(); }
}

async function interrupted_chunks(source, target) {
  await until(() => cl.log(source).includes(`snapshot transfer paused for peer ${target}`),
    'sender did not pause after its first chunk');
  const root = cl.dbPath(target) + '.repl';
  const directories = fs.readdirSync(root).filter((name) => /^g-[0-9a-f]{32}$/.test(name));
  const length = fs.statSync(path.join(root, directories[0], 'snapshot.incoming')).size;
  gate.ok(length > 0 && length < 1024 * 1024, 'transfer stopped with a partial image', length);
  await cl.kill(target);
  await cl.start(target);
  gate.ok(fs.readdirSync(root).every((name) => !/^g-[0-9a-f]{32}$/.test(name)),
    'restart reclaims the unpublished partial generation');
  await failpoint(target, 'mfSnapshotPauseReceiveRebuild', 'alwaysOn');
  await failpoint(source, 'mfSnapshotPauseSend', 'off');
}

async function paused_rebuild(source, target) {
  await until(() => cl.log(target).includes('received snapshot waiting before Engine rebuild'),
    'receiver did not pause after selecting its image');
  await sleep(1500);
  const hello_start = Date.now();
  await cl.hello(target);
  gate.ok(Date.now() - hello_start < 1000, 'hello replies while the Engine is rebuilding');
  const status = await cl.status(source);
  gate.ok(status.members[target].health === 1,
    'snapshot status polling keeps the source in contact during rebuild');
  const before = journal(source).base;
  const marker = cl.log(source).length;
  await failpoint(source, 'mfSnapshotNow', { times: 1 });
  await until(() => journal(source).base !== before ||
    cl.log(source).slice(marker).includes('SnapshotTransferPinned'),
    'source did not preserve the leased image tail');
  gate.ok(journal(source).base === before, 'source cannot retire a tail leased by a transfer');
  const images = fs.readdirSync(storage(source).directory).filter((name) => name.endsWith('.mfs'));
  gate.ok(images.length === 1, 'a deferred compactor does not accumulate unused images', images);
  await cl.kill(target);
  await cl.start(target);
  gate.ok(storage(target).metadata.length === 96,
    'post-selection crash reopens the selected image before serving');
}

async function resync_member(fixture, i, wiped) {
  const primary = await cl.waitPrimary();
  const old_member = storage(i).metadata.subarray(32, 48).toString('hex');
  await cl.kill(i);
  if (wiped) wipe(i);
  await fixture.docs.updateOne({ _id: 0 }, { $set: { revision: wiped ? 2 : 1 } },
    { writeConcern: { w: 'majority' } });
  const base = await compact(primary);
  if (!wiped) await failpoint(primary, 'mfSnapshotPauseSend', 'alwaysOn');
  let stop = false;
  let writes = 0;
  const writer = (async () => {
    while (!stop) {
      await fixture.client.db('snapshot').collection('counter').updateOne({ _id: 1 },
        { $inc: { n: 1 } }, { upsert: true, writeConcern: { w: 'majority' } });
      writes++;
      await sleep(5);
    }
  })();
  try {
    await cl.start(i);
    if (!wiped) {
      await interrupted_chunks(primary, i);
      await paused_rebuild(primary, i);
    }
    await until(() => {
      try { return storage(i).metadata.length === 96; }
      catch (error) { if (error.code === 'ENOENT') return false; throw error; }
    }, 'received generation not selected');
  } finally { stop = true; await writer; }
  await cl.waitConverged();
  gate.ok(writes > 0, `${wiped ? 'wiped' : 'lagging'} sync allows majority writes`, writes);
  const received = storage(i);
  gate.ok(journal(i).base >= base, 'receiver installed the offered nonzero base');
  const member = received.metadata.subarray(32, 48).toString('hex');
  gate.ok(wiped ? member !== old_member : member === old_member,
    wiped ? 'wiped receiver chooses a fresh identity' : 'lagging receiver keeps its identity');
  const source = storage(primary).metadata.subarray(32, 48).toString('hex');
  gate.ok(member !== source, 'receiver never adopts the source member identity');
  const generations = fs.readdirSync(received.root).filter((name) => /^g-[0-9a-f]{32}$/.test(name));
  gate.ok(generations.length === 1, 'unselected generation directories reclaimed', generations);
  gate.ok(!fs.existsSync(path.join(received.root, 'replication.journal')),
    'unreachable legacy journal reclaimed after durable selection');
  await assert_rows(i, wiped ? 'wiped' : 'lagging');
}

async function leader_change(fixture) {
  const primary = await cl.waitPrimary();
  const target = (primary + 1) % 3;
  const next = (primary + 2) % 3;
  await cl.kill(target);
  wipe(target);
  await fixture.docs.updateOne({ _id: 0 }, { $set: { revision: 3 } },
    { writeConcern: { w: 'majority' } });
  await compact(primary);
  await compact(next);
  const old_term = Number((await cl.status(primary)).term);
  await failpoint(primary, 'mfSnapshotPauseSend', 'alwaysOn');
  await cl.start(target);
  await until(() => cl.log(primary).includes(`snapshot transfer paused for peer ${target}`),
    'old source did not start its transfer');
  await failpoint(target, 'mfSnapshotPauseReceive', 'alwaysOn');
  await failpoint(primary, 'mfSnapshotPauseSend', 'off');
  await until(() => cl.log(target).includes(`before adoption in term ${old_term}`),
    'old image did not finish private validation');
  const candidate = await cl.direct(next);
  try { await candidate.db('admin').command({ replSetFreeze: 0 }); }
  finally { await candidate.close(); }
  const old = await cl.direct(primary);
  try { await old.db('admin').command({ replSetStepDown: 60, force: true }); }
  finally { await old.close(); }
  const elected = await cl.waitPrimary(20000, primary);
  gate.ok(elected === next, 'another compacted member becomes the snapshot source', elected);
  const new_term = Number((await cl.status(elected)).term);
  await until(() => cl.log(target).includes(`before adoption in term ${new_term}`),
    'new leader did not replace the old receiver session');
  gate.ok(!cl.log(target).includes(`from term ${old_term}`),
    'a superseded image never crosses adoption');
  await fixture.client.db('snapshot').collection('counter').updateOne({ _id: 1 },
    { $inc: { n: 1 } }, { writeConcern: { w: 'majority' } });
  gate.ok(true, 'majority writes continue while the new image is privately staged');
  await failpoint(target, 'mfSnapshotPauseReceive', 'off');
  await cl.waitConverged();
  gate.ok(cl.log(target).includes(`from term ${new_term}`), 'current leader image adopted');
  await assert_rows(target, 'leader-change receiver');
}

async function auth_restart() {
  await Promise.all(cl.procs.map((_, i) => cl.kill(i)));
  cl.extraArgs.push('--auth');
  cl.credentials = 'snapshotAdmin:snapshot-admin-pass@';
  await cl.startAll();
  const primary = await cl.waitPrimary();
  await cl.waitConverged();
  const reader = new MongoClient(`mongodb://snapshotReader:snapshot-reader-pass@` +
    `${cl.host(primary)}/?directConnection=true&authSource=admin`);
  try {
    await reader.connect();
    gate.ok(await reader.db('snapshot').collection('docs').countDocuments() === 194,
      'snapshot credentials authenticate after all members restart');
    await gate.throws(
      () => reader.db('snapshot').collection('docs').insertOne({ _id: 'forbidden' }),
      (error) => error.code === 13, 'received database-scoped read grant refuses writes');
  } finally { await reader.close(); }
  for (let i = 0; i < cl.size; i++) await assert_rows(i, `restarted member ${i}`);
  return primary;
}

async function auth_resync(primary) {
  const target = (primary + 1) % 3;
  await cl.kill(target);
  wipe(target);
  const root = await cl.client();
  await root.db('snapshot').collection('counter').updateOne({ _id: 1 }, { $inc: { n: 1 } },
    { writeConcern: { w: 'majority' } });
  await compact(primary);
  await cl.start(target);
  await cl.waitConverged();
  gate.ok(storage(target).metadata.length === 96,
    'an auth-required wiped member receives its users through cluster-key RPCs');
  await assert_rows(target, 'auth-required receiver');
  const reader = new MongoClient(`mongodb://snapshotReader:snapshot-reader-pass@` +
    `${cl.host(target)}/?directConnection=true&authSource=admin`);
  try {
    await reader.connect();
    const count = await reader.db('snapshot').collection('docs').countDocuments({},
      { readPreference: 'secondary' });
    gate.ok(count === 194, 'received reader credential and database grant work on the new member');
  } finally { await reader.close(); }
}

async function main() {
  try {
    const fixture = await seed();
    await assert_peer_auth(fixture.primary);
    const lagging = (fixture.primary + 1) % 3;
    await resync_member(fixture, lagging, false);
    await elect(lagging);
    await assert_history(lagging, fixture);
    const wiped = (lagging + 1) % 3;
    await resync_member(fixture, wiped, true);
    await elect(wiped);
    await assert_history(wiped, fixture);
    await leader_change(fixture);
    await auth_resync(await auth_restart());
  } catch (error) {
    gate.ok(false, 'transfer scenarios completed', error.stack || String(error));
    for (let i = 0; i < cl.size; i++) {
      console.log(`member ${i}:\n` + cl.log(i).split('\n').slice(-30).join('\n'));
    }
  } finally { await cl.close(); }
  gate.done();
}
main().catch((error) => { console.error(error); process.exitCode = 1; });
