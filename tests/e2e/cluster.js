// P4's own gate: a three-member MultiforaDB replica set driven through the
// official driver and raw commands. Self-contained: it spawns its members
// (needs no server running) and kills them with SIGKILL to test crashes.
// Usage:
//
//   node tests/e2e/cluster.js            # every section
//   node tests/e2e/cluster.js failover   # sections whose name contains "failover"
//
// What it measures is listed in docs/P4_CLUSTER_DESIGN_REVIEW.md §7. Each
// section stands up its own set, so one failure does not cascade.
'use strict';
const fs = require('fs');
const path = require('path');
const { spawn } = require('child_process');
const { Binary, Long, ObjectId } = require('mongodb');
const crypto = require('crypto');
const { Cluster, Gate, sleep, BIN } = require('./cluster-lib');

const gate = new Gate('cluster');
const only = process.argv[2] || '';
let port = 28400;
const nextPorts = () => { const p = port; port += 10; return p; };

const failpoint = async (cl, i, name, mode, data) => {
  const d = await cl.direct(i);
  try { await d.db('admin').command({ configureFailPoint: name, mode, ...(data ? { data } : {}) }); } finally { await d.close(); }
};
const others = (p, n = 3) => [...Array(n).keys()].filter((i) => i !== p);
// The driver writes its own session fields over a command's, so statements
// that test the session and transaction number go over `cl.raw`.
const newLsid = () => ({ id: new Binary(crypto.randomBytes(16), 4) });
// A write concern failure is thrown by the driver even though the write
// happened; the reply it carries is what is asserted.
const wcReply = async (fn) => { try { return await fn(); } catch (e) { if (e.result) return e.result; throw e; } };

async function section(name, size, fn, opts = {}) {
  if (only && !name.includes(only)) return;
  console.log(`-- ${name}`);
  const cl = new Cluster({ size, basePort: nextPorts(), extraArgs: ['--enable-test-commands'], ...opts });
  // A section that hangs (a write waiting on a majority that never forms) is a
  // failure: each one gets five minutes.
  let timer;
  const watchdog = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error('section exceeded 300 s')), 300000);
  });
  try {
    await cl.startAll();
    await Promise.race([fn(cl), watchdog]);
  } catch (e) {
    gate.ok(false, `${name}: completed`, e && e.stack);
    for (let i = 0; i < size; i++) console.log(`   log ${i}:\n` + cl.log(i).split('\n').slice(-15).join('\n'));
  } finally {
    clearTimeout(timer);
    await cl.close();
  }
}

async function main() {
  await section('uninitialized member', 1, async (cl) => {
    const d = await cl.direct(0);
    const admin = d.db('admin');
    const h = await admin.command({ hello: 1 });
    gate.ok(h.isWritablePrimary === false && h.secondary === false && h.isreplicaset === true,
      'hello before initiate is neither primary nor secondary', h);
    await gate.throws(() => admin.command({ replSetGetStatus: 1 }), (e) => e.code === 94, 'replSetGetStatus is NotYetInitialized (94)');
    await gate.throws(() => d.db('t').collection('a').insertOne({}), (e) => e.code === 10107, 'a write is NotWritablePrimary (10107)');
    await gate.throws(() => admin.command({ replSetInitiate: { _id: 'other', members: [{ _id: 0, host: cl.host(0) }] } }),
      (e) => e.code === 93, 'a config naming another set is InvalidReplicaSetConfig (93)');
    await gate.throws(() => admin.command({ replSetInitiate: { _id: 'rs0', members: [{ _id: 0, host: '127.0.0.1:1' }] } }),
      (e) => e.code === 93, 'a config not naming this member is refused');
    await gate.throws(() => admin.command({ mfReplAppend: 1, setName: 'rs0' }), (e) => e.code === 13,
      'an internal command without the cluster key is Unauthorized (13)');
    await admin.command({ replSetInitiate: 1 });
    gate.ok((await cl.waitPrimary()) === 0, 'replSetInitiate with no config makes a set of one');
    await gate.throws(() => admin.command({ replSetInitiate: 1 }), (e) => e.code === 23, 'a second initiate is AlreadyInitialized (23)');
    await d.close();
  });

  await section('replication and topology', 3, async (cl) => {
    const p = await cl.initiate();
    await cl.waitConverged();
    for (let i = 0; i < 3; i++) {
      const h = await cl.hello(i);
      gate.ok(h.setName === 'rs0' && h.hosts.length === 3 && h.me === cl.host(i) && h.primary === cl.host(p),
        `member ${i} hello names the set, its hosts, itself and the primary`, h);
      gate.ok(h.isWritablePrimary === (i === p) && h.secondary === (i !== p), `member ${i} reports its own role`);
      if (i === p) gate.ok(h.electionId instanceof ObjectId && h.electionId.toHexString().startsWith('7fffffff'), 'the primary reports a pv1 electionId');
    }
    const c = await cl.client();
    const col = c.db('t').collection('a');
    await col.insertMany([...Array(200).keys()].map((i) => ({ _id: i, v: i })), { writeConcern: { w: 'majority' } });
    await col.createIndex({ v: 1 }, { unique: true });
    await col.updateMany({ v: { $lt: 50 } }, { $set: { small: true } }, { writeConcern: { w: 3, wtimeout: 10000 } });
    await col.deleteMany({ v: { $gte: 150 } }, { writeConcern: { w: 'majority' } });
    await c.db('t').collection('gone').insertOne({ x: 1 });
    await c.db('t').collection('gone').drop();
    await c.db('t').collection('src').insertOne({ x: 1 });
    await c.db('t').collection('src').rename('dst');
    await cl.waitConverged();
    for (const i of others(p)) {
      const d = await cl.direct(i);
      const sec = d.db('t').collection('a');
      const n = await sec.countDocuments({}, { readPreference: 'secondary' });
      const small = await sec.countDocuments({ small: true }, { readPreference: 'secondary' });
      const idx = (await sec.listIndexes({ readPreference: 'secondary' }).toArray()).map((x) => x.name).sort();
      const names = (await d.db('t').listCollections({}, { readPreference: 'secondary' }).toArray()).map((x) => x.name).sort();
      gate.ok(n === 150 && small === 50, `secondary ${i} holds every replicated write`, { n, small });
      gate.ok(JSON.stringify(idx) === JSON.stringify(['_id_', 'v_1']), `secondary ${i} holds the index`, idx);
      gate.ok(JSON.stringify(names) === JSON.stringify(['a', 'dst']), `secondary ${i} applied the drop and the rename`, names);
      await gate.throws(() => sec.insertOne({ _id: 'x' }), (e) => e.code === 10107, `secondary ${i} refuses a write (10107)`);
      await d.close();
    }
    const r = await wcReply(() => c.db('t').command({ insert: 'a', documents: [{ _id: 'w4' }], writeConcern: { w: 4 } }));
    gate.ok(r.n === 1 && r.writeConcernError && r.writeConcernError.code === 100,
      'w: 4 on three members applies the write and answers UnsatisfiableWriteConcern (100)', r);
  });

  await section('write concern and majority reads under lag', 3, async (cl) => {
    const p = await cl.initiate();
    await cl.waitConverged();
    const d = await cl.direct(p);
    const col = d.db('t').collection('a');
    await col.insertOne({ _id: 'base', n: 0 }, { writeConcern: { w: 'majority' } });
    for (const i of others(p)) await failpoint(cl, i, 'stopReplProducer', 'alwaysOn');
    await col.updateOne({ _id: 'base' }, { $set: { n: 1 } });
    await col.insertOne({ _id: 'local' });
    const r = await wcReply(() => d.db('t').command({ insert: 'a', documents: [{ _id: 'maj' }], writeConcern: { w: 'majority', wtimeout: 300 } }));
    gate.ok(r.n === 1 && r.writeConcernError?.code === 64 && r.writeConcernError?.errInfo?.wtimeout === true,
      'majority with replication stopped times out (64, errInfo.wtimeout) and keeps the write', r);
    const local = await col.find().sort({ _id: 1 }).toArray();
    const majority = await col.find({}, { readConcern: { level: 'majority' } }).sort({ _id: 1 }).toArray();
    gate.ok(local.length === 3 && local.find((x) => x._id === 'base').n === 1, 'a local read sees the uncommitted writes');
    gate.ok(majority.length === 1 && majority[0].n === 0, 'a majority read sees only the commit point', majority);
    for (const i of others(p)) await failpoint(cl, i, 'stopReplProducer', 'off');
    await cl.waitConverged();
    const after = await col.find({}, { readConcern: { level: 'majority' } }).toArray();
    gate.ok(after.length === 3, 'once replication resumes the majority read catches up', after);
    const lin = await col.find({ _id: 'base' }, { readConcern: { level: 'linearizable' } }).toArray();
    gate.ok(lin.length === 1 && lin[0].n === 1, 'a linearizable read is served by the primary');
    await d.close();
  });

  await section('index builds wait for their commit quorum', 3, async (cl) => {
    const p = await cl.initiate();
    await cl.waitConverged();
    const lagging = others(p)[0];
    await failpoint(cl, lagging, 'stopReplProducer', 'alwaysOn');
    const d = await cl.direct(p);
    const db = d.db('t');
    const r = await db.command({ createIndexes: 'q', indexes: [{ key: { a: 1 }, name: 'a_1' }], commitQuorum: 'majority' });
    gate.ok(r.commitQuorum === 'majority', 'a majority build answers once a majority holds it', r);
    await gate.throws(() => db.command({ createIndexes: 'q', indexes: [{ key: { b: 1 }, name: 'b_1' }], maxTimeMS: 1000 }),
      (e) => e.code === 50, 'the default votingMembers quorum waits for every member (MaxTimeMSExpired with one held still)');
    await gate.throws(() => db.command({ createIndexes: 'q', indexes: [{ key: { c: 1 }, name: 'c_1' }], commitQuorum: 4 }),
      (e) => e.code === 100, 'a quorum larger than the set is refused before building');
    await gate.throws(() => db.command({ createIndexes: 'q', indexes: [{ key: { c: 1 }, name: 'c_1' }], commitQuorum: 'nope' }),
      (e) => e.code === 79, 'an unknown quorum mode is refused (79)');
    await failpoint(cl, lagging, 'stopReplProducer', 'off');
    await d.close();
  });

  await section('failover and retryable writes', 3, async (cl) => {
    const p = await cl.initiate();
    await cl.waitConverged();
    const c = await cl.client({ retryWrites: true });
    const col = c.db('t').collection('a');
    await col.insertOne({ _id: 'c', n: 0 }, { writeConcern: { w: 'majority' } });
    // A raw retryable statement, so its exact reply can be compared after the
    // failover: findAndModify with a post-image.
    const statement = { findAndModify: 'a', query: { _id: 'c' }, update: { $inc: { n: 1 } }, new: true,
      lsid: newLsid(), txnNumber: Long.fromNumber(7), writeConcern: { w: 'majority' } };
    const first = await cl.raw(p, 't', statement);
    gate.ok(first.value?.n === 1, 'the retryable findAndModify ran once');
    const t0 = Date.now();
    await cl.kill(p);
    const p2 = await cl.waitPrimary(20000, p);
    gate.ok(Date.now() - t0 < 10000, `a new primary is elected (${Date.now() - t0} ms)`);
    await col.updateOne({ _id: 'c' }, { $set: { n: 100 } }, { writeConcern: { w: 'majority' } });
    const retried = await cl.raw(p2, 't', statement);
    gate.ok(retried.value?.n === 1, 'the same statement on the new primary returns its original post-image', retried.value);
    gate.ok((await col.findOne({ _id: 'c' })).n === 100, 'and does not run again');
    // The driver retries a write that meets the next failover; the set must
    // have its majority back first.
    await cl.start(p);
    await cl.waitConverged(30000);
    // The driver retries a write once; a write that meets a member which is
    // already gone (refused connect) before the set has elected again is the
    // application's to retry, and an insert that did land answers 11000.
    const insist = async (doc) => {
      for (let attempt = 0; ; attempt++) {
        try { return await col.insertOne(doc); } catch (e) {
          if (e.code === 11000) return null;
          if (attempt === 10) throw e;
          await sleep(300);
        }
      }
    };
    const writes = (async () => {
      for (let i = 0; i < 30; i++) { await insist({ _id: `r${i}` }); await sleep(25); }
    })();
    writes.catch(() => {});
    await sleep(200);
    await cl.kill(p2);
    await writes;
    await cl.waitPrimary(20000, p2);
    let count = -1;
    for (let attempt = 0; attempt < 10 && count < 0; attempt++) {
      count = await col.countDocuments({ _id: { $regex: /^r/ } }).catch(() => -1);
      if (count < 0) await sleep(300);
    }
    gate.ok(count === 30, 'every write lands exactly once across a second failover', count);
    await cl.start(p2);
    await cl.waitConverged(30000);
    gate.ok(true, 'the killed members rejoin as secondaries');
  });

  await section('a primary that loses its majority steps down', 3, async (cl) => {
    const p = await cl.initiate();
    await cl.waitConverged();
    // Alive but silent: what a partition looks like from the primary's side.
    for (const i of others(p)) cl.pause(i);
    let stepped = false;
    const t0 = Date.now();
    while (!stepped && Date.now() - t0 < 10000) {
      await sleep(100);
      stepped = (await cl.hello(p)).isWritablePrimary === false;
    }
    gate.ok(stepped, `the isolated primary stops accepting writes (${Date.now() - t0} ms)`);
    const d = await cl.direct(p);
    await gate.throws(() => d.db('t').collection('a').insertOne({ _id: 'isolated' }), (e) => e.code === 10107,
      'a write to it is NotWritablePrimary');
    await d.close();
    for (const i of others(p)) cl.resume(i);
    await cl.waitPrimary(20000);
  });

  await section('transactions across failover', 3, async (cl) => {
    const p = await cl.initiate();
    await cl.waitConverged();
    const c = await cl.client();
    await c.db('t').collection('a').insertOne({ _id: 0 }, { writeConcern: { w: 'majority' } });
    await c.db('t').collection('b').insertOne({ _id: 0 }, { writeConcern: { w: 'majority' } });
    const target = c.db('t').collection('output');
    await target.createIndex({ k: 1 }, { unique: true });
    const rejected = c.startSession();
    try {
      rejected.startTransaction();
      await target.insertMany([{ _id: 3, k: 9 }, { _id: 4, k: 9 }], { session: rejected });
      await gate.throws(() => rejected.commitTransaction(), e => e.code === 96 || e.code === 11000,
        'conflicting keys reject the entire transaction');
    } finally {
      await rejected.endSession();
    }
    await c.db('t').collection('input').insertOne({ _id: 7, k: 1 });
    await c.db('t').collection('input').aggregate([{ $out: 'output' }], {
      writeConcern: { w: 'majority' },
    }).toArray();
    const committed = newLsid();
    const open = newLsid();
    const t = (doc, lsid) => ({ ...doc, lsid, autocommit: false, txnNumber: Long.fromNumber(1) });
    await cl.raw(p, 't', t({ insert: 'a', documents: [{ _id: 1 }], startTransaction: true }, committed));
    await cl.raw(p, 't', t({ insert: 'b', documents: [{ _id: 1 }] }, committed));
    const commit = t({ commitTransaction: 1, writeConcern: { w: 'majority' } }, committed);
    await cl.raw(p, 'admin', commit);
    await cl.raw(p, 't', t({ insert: 'a', documents: [{ _id: 2 }], startTransaction: true }, open));
    await cl.kill(p);
    const p2 = await cl.waitPrimary(20000, p);
    const again = await cl.raw(p2, 'admin', commit);
    gate.ok(again.ok === 1, 'a committed transaction commits again on the new primary');
    const rows = await target.find().toArray();
    const indexes = await target.listIndexes().toArray();
    gate.ok(rows.length === 1 && rows[0]._id === 7, 'replacement survives failover');
    gate.ok(indexes.some(ix => ix.name === 'k_1' && ix.unique), 'replacement preserves unique on failover');
    const a = await c.db('t').collection('a').find().toArray();
    const b = await c.db('t').collection('b').find().toArray();
    gate.ok(a.length === 2 && b.length === 2, 'both of its collections hold its writes', { a, b });
    await gate.throws(() => cl.raw(p2, 'admin', t({ commitTransaction: 1 }, open)),
      (e) => e.code === 251 && e.errorLabels?.includes('TransientTransactionError'),
      'an uncommitted transaction is NoSuchTransaction (251) on the new primary');
    gate.ok(!a.some((x) => x._id === 2), 'and its write is absent');

  });

  await section('rollback of a losing branch', 3, async (cl) => {
    const p = await cl.initiate();
    await cl.waitConverged();
    const c = await cl.client();
    const col = c.db('t').collection('a');
    await col.insertOne({ _id: 'base', n: 0 }, { writeConcern: { w: 'majority' } });
    for (const i of others(p)) await failpoint(cl, i, 'stopReplProducer', 'alwaysOn');
    const retry = { update: 'a', updates: [{ q: { _id: 'base' }, u: { $set: { n: 1 } } }], lsid: newLsid(), txnNumber: Long.fromNumber(3) };
    await cl.raw(p, 't', retry);
    await col.insertOne({ _id: 'losing' });
    // commitQuorum 0: the build must not wait for members held still above.
    await col.createIndex({ lost: 1 }, { commitQuorum: 0 });
    await cl.kill(p);
    for (const i of others(p)) await failpoint(cl, i, 'stopReplProducer', 'off');
    const p2 = await cl.waitPrimary(20000, p);
    await col.insertOne({ _id: 'winning' }, { writeConcern: { w: 'majority' } });
    await cl.start(p);
    await cl.waitConverged(30000);
    for (let i = 0; i < 3; i++) {
      const x = await cl.direct(i);
      const docs = await x.db('t').collection('a').find({}, { readPreference: 'secondaryPreferred' }).sort({ _id: 1 }).toArray();
      const idx = (await x.db('t').collection('a').listIndexes({ readPreference: 'secondaryPreferred' }).toArray()).map((y) => y.name);
      gate.ok(JSON.stringify(docs) === JSON.stringify([{ _id: 'base', n: 0 }, { _id: 'winning' }]),
        `member ${i} holds exactly the winning branch`, docs);
      gate.ok(!idx.includes('lost_1'), `member ${i} has no index from the losing branch`, idx);
      await x.close();
    }
    gate.ok(/rolls back/.test(cl.log(p)) && /rollback complete/.test(cl.log(p)), 'the old primary logged its rollback');
    // The losing retry was never committed: on the new branch it runs.
    const r = await cl.raw(p2, 't', retry);
    gate.ok(r.nModified === 1, 'a retry whose first attempt was rolled back executes on the new branch', r);
    gate.ok(p2 !== p, 'the losing member was not re-elected before it rolled back');
  });

  await section('restart, resync and step down', 3, async (cl) => {
    let p = await cl.initiate();
    await cl.waitConverged();
    const c = await cl.client();
    const col = c.db('t').collection('a');
    await col.insertMany([...Array(500).keys()].map((i) => ({ _id: i, pad: 'x'.repeat(100) })), { writeConcern: { w: 'majority' } });
    await col.createIndex({ pad: 1 });
    await c.db('admin').command({ createUser: 'u', pwd: 'p', roles: ['root'] });
    await Promise.all([0, 1, 2].map((i) => cl.kill(i)));
    await Promise.all([0, 1, 2].map((i) => cl.start(i)));
    p = await cl.waitPrimary(30000);
    await cl.waitConverged(30000);
    gate.ok((await col.countDocuments()) === 500, 'every member killed at once: the set comes back with its data');
    // A member that lost its whole data directory resyncs from the journal.
    const wiped = others(p)[0];
    await cl.kill(wiped);
    fs.rmSync(path.dirname(cl.dbPath(wiped)), { recursive: true, force: true });
    await cl.start(wiped);
    await cl.waitConverged(30000);
    const w = await cl.direct(wiped);
    const n = await w.db('t').collection('a').countDocuments({}, { readPreference: 'secondary' });
    const idx = (await w.db('t').collection('a').listIndexes({ readPreference: 'secondary' }).toArray()).map((y) => y.name);
    const users = await w.db('admin').command({ usersInfo: 1, $readPreference: { mode: 'secondary' } });
    gate.ok(n === 500 && idx.includes('pad_1'), 'a wiped member resyncs its documents and indexes', { n, idx });
    gate.ok(users.users.length === 1 && users.users[0].user === 'u', 'and the users');
    await w.close();
    // replSetStepDown hands the primary to a caught-up secondary.
    const d = await cl.direct(p);
    await d.db('admin').command({ replSetStepDown: 30, secondaryCatchUpPeriodSecs: 5 });
    const h = await d.db('admin').command({ hello: 1 });
    gate.ok(h.isWritablePrimary === false, 'the stepped-down member reports itself not writable');
    await d.close();
    const p2 = await cl.waitPrimary(20000, p);
    gate.ok(p2 !== p, 'another member becomes primary');
    await col.insertOne({ _id: 'after-stepdown' }, { writeConcern: { w: 'majority' } });
    gate.ok(true, 'writes continue through the driver');
  });

  // An Engine opened from its log has counted its writes in the WAL's
  // sequence; the change feed numbered from 1 again, so the first writes after
  // a restart were stamped below every snapshot already taken.
  await section('snapshots after every member restarts', 3, async (cl) => {
    await cl.initiate();
    await cl.waitConverged();
    const c = await cl.client();
    const col = c.db('t').collection('a');
    for (let i = 0; i < 20; i++) await col.insertOne({ _id: i, v: 0 }, { writeConcern: { w: 'majority' } });
    await Promise.all([0, 1, 2].map((i) => cl.kill(i)));
    await Promise.all([0, 1, 2].map((i) => cl.start(i)));
    const p = await cl.waitPrimary(30000);
    await cl.waitConverged(30000);
    const lsid = newLsid();
    const t = (doc) => ({ ...doc, lsid, autocommit: false, txnNumber: Long.fromNumber(1) });
    const first = await cl.raw(p, 't', t({ find: 'a', filter: { _id: 5 }, startTransaction: true, readConcern: { level: 'snapshot' } }));
    await col.updateOne({ _id: 5 }, { $set: { v: 1 } }, { writeConcern: { w: 'majority' } });
    await col.insertOne({ _id: 'late' }, { writeConcern: { w: 'majority' } });
    const again = await cl.raw(p, 't', t({ find: 'a', filter: { _id: { $in: [5, 'late'] } } }));
    const seen = again.cursor.firstBatch;
    gate.ok(first.cursor.firstBatch[0].v === 0 && seen.length === 1 && seen[0].v === 0,
      'a transaction opened after the restart does not see a later update or insert', seen);
    await cl.raw(p, 'admin', t({ abortTransaction: 1 }));
  });

  await section('a member short of space defers its apply instead of rebuilding', 3, async (cl) => {
    const p = await cl.initiate();
    await cl.waitConverged();
    const c = await cl.client();
    const col = c.db('t').collection('a');
    await col.insertOne({ _id: 0 }, { writeConcern: { w: 3 } });
    const s = others(p)[0];
    await failpoint(cl, s, 'mfPreparedApplyNoSpace', { times: 8 });
    await col.insertOne({ _id: 1 }, { writeConcern: { w: 'majority' } });
    await cl.waitConverged(30000);
    const x = await cl.direct(s);
    const n = await x.db('t').collection('a').countDocuments({}, { readPreference: 'secondary' });
    await x.close();
    gate.ok(n === 2, 'the member applies the entry once the shortage passes', n);
    gate.ok(/deferred \(NoSpaceLeft\)/.test(cl.log(s)), 'it logged the deferral');
    gate.ok(!/rebuilding/.test(cl.log(s)), 'and did not rebuild its Engine');
  });

  await section('TTL and change streams', 3, async (cl) => {
    const p = await cl.initiate();
    await cl.waitConverged();
    const c = await cl.client();
    const col = c.db('t').collection('ttl');
    await col.createIndex({ at: 1 }, { expireAfterSeconds: 1 });
    const watched = c.db('t').collection('watched');
    const stream = watched.watch();
    const sd = await cl.direct(others(p)[0]);
    const secStream = sd.db('t').collection('watched').watch([], { readPreference: 'secondary' });
    // A driver opens a stream lazily, on its first read.
    await stream.tryNext();
    await secStream.tryNext();
    await col.insertOne({ _id: 1, at: new Date(Date.now() - 60000) }, { writeConcern: { w: 'majority' } });
    await watched.insertOne({ _id: 'e1' }, { writeConcern: { w: 'majority' } });
    const ev = await stream.next();
    gate.ok(ev.operationType === 'insert' && ev.documentKey._id === 'e1', 'a change stream on the primary sees the insert');
    const sev = await secStream.next();
    gate.ok(sev.operationType === 'insert' && sev.documentKey._id === 'e1', 'a change stream on a secondary sees the replicated insert');
    await stream.close(); await secStream.close(); await sd.close();
    let gone = false;
    for (let t = 0; t < 40 && !gone; t++) { await sleep(250); gone = (await col.countDocuments()) === 0; }
    gate.ok(gone, 'the primary expires the document');
    await cl.waitConverged();
    for (const i of others(p)) {
      const x = await cl.direct(i);
      gate.ok((await x.db('t').collection('ttl').countDocuments({}, { readPreference: 'secondary' })) === 0,
        `secondary ${i} applied the primary's expiry`);
      await x.close();
    }
  });

  // Entries of document actions only reach a secondary's Engine through the
  // prepared apply; the collection exists first, so none of these carries the
  // implicit create that sends an entry down the redo path.
  await section('change streams on a secondary match the primary event for event', 3, async (cl) => {
    const p = await cl.initiate();
    await cl.waitConverged();
    const c = await cl.client();
    const col = c.db('t').collection('ev');
    await col.insertOne({ _id: 'seed' }, { writeConcern: { w: 3 } });
    const stream = col.watch();
    const sd = await cl.direct(others(p)[0]);
    const secStream = sd.db('t').collection('ev').watch([], { readPreference: 'secondary' });
    await stream.tryNext();
    await secStream.tryNext();
    const w = { writeConcern: { w: 3 } };
    await col.insertOne({ _id: 1, a: 1, b: { c: 1 } }, w);
    await col.updateOne({ _id: 1 }, { $set: { 'b.c': 2 }, $unset: { a: '' } }, w);
    await col.replaceOne({ _id: 1 }, { z: 1 }, w);
    await col.deleteOne({ _id: 1 }, w);
    const shape = (e) => JSON.stringify([e._id, e.operationType, e.documentKey, e.updateDescription, e.fullDocument]);
    const mine = []; const theirs = [];
    for (let i = 0; i < 4; i++) { mine.push(shape(await stream.next())); theirs.push(shape(await secStream.next())); }
    gate.ok(JSON.stringify(mine) === JSON.stringify(theirs),
      'insert, update, replace and delete reach the secondary with the same tokens and descriptions', { mine, theirs });
    gate.ok(JSON.parse(theirs[1])[3]?.updatedFields?.['b.c'] === 2, 'the update carries its description', theirs[1]);
    await stream.close(); await secStream.close(); await sd.close();
  });

  await section('change streams: committed events, resumed across a failover', 3, async (cl) => {
    const p = await cl.initiate();
    await cl.waitConverged();
    const c = await cl.client();
    const col = c.db('t').collection('s');
    const stream = col.watch();
    await stream.tryNext();
    for (const i of others(p)) await failpoint(cl, i, 'stopReplProducer', 'alwaysOn');
    const d = await cl.direct(p);
    await d.db('t').collection('s').insertOne({ _id: 'pending' });
    await d.close();
    const early = await stream.tryNext();
    gate.ok(early === null, 'an event the set has not committed is not shown', early);
    for (const i of others(p)) await failpoint(cl, i, 'stopReplProducer', 'off');
    const shown = await stream.next();
    gate.ok(shown.documentKey._id === 'pending', 'it is shown once it commits');
    const token = stream.resumeToken;
    await stream.close();
    await cl.kill(p);
    await cl.waitPrimary(20000, p);
    await col.insertOne({ _id: 'after' }, { writeConcern: { w: 'majority' } });
    const resumed = col.watch([], { resumeAfter: token });
    const next = await resumed.next();
    gate.ok(next.documentKey._id === 'after', 'a token from the old primary resumes on the new one at the next event', next.documentKey);
    await resumed.close();
  });

  await section('auth across members', 3, async (cl) => {
    // `--auth` set: no unauthenticated replSetInitiate or createUser, loopback
    // included, since behind a gateway on the same host every client is
    // loopback. The first login is the --bootstrap-user, root until the set has
    // a user; then every member authenticates the first real one, because
    // users replicate.
    {
      const { MongoClient } = require('mongodb');
      const anon = new MongoClient(`mongodb://${cl.host(0)}/?directConnection=true`, { serverSelectionTimeoutMS: 5000 });
      await anon.connect();
      await gate.throws(() => anon.db('admin').command({ replSetInitiate: cl.config() }),
        (e) => e.code === 13, 'an unauthenticated replSetInitiate is refused on loopback');
      await anon.close();
    }
    const p = await cl.initiate();
    const local = await cl.direct(p);
    await gate.throws(() => local.db('admin').command({ createUser: 'reader', pwd: 'pw', roles: [{ role: 'read', db: 't' }] }),
      (e) => e.code === 2, 'the first user must be root, or the set is left with no administrator');
    await local.db('admin').command({ createUser: 'root', pwd: 'pw', roles: ['root'], writeConcern: { w: 'majority' } });
    await local.close();
    await gate.throws(() => cl.direct(p), (e) => e.code === 18 || /auth/i.test(e.message),
      'the bootstrap login stops working once a user exists');
    cl.credentials = 'root:pw@';
    await cl.waitConverged();
    const { MongoClient } = require('mongodb');
    const hosts = cl.ports.map((x) => `127.0.0.1:${x}`).join(',');
    const anon = new MongoClient(`mongodb://${hosts}/?replicaSet=rs0`, { serverSelectionTimeoutMS: 5000 });
    await anon.connect();
    await gate.throws(() => anon.db('t').collection('a').insertOne({}), (e) => e.code === 13, 'an unauthenticated write is Unauthorized (13)');
    await anon.close();
    const authed = new MongoClient(`mongodb://root:pw@${hosts}/?replicaSet=rs0&authSource=admin`, { serverSelectionTimeoutMS: 5000 });
    await authed.connect();
    await authed.db('t').collection('a').insertOne({ _id: 1 }, { writeConcern: { w: 'majority' } });
    await cl.waitConverged();
    for (const i of others(p)) {
      const sec = new MongoClient(`mongodb://root:pw@127.0.0.1:${cl.ports[i]}/?directConnection=true&authSource=admin`);
      await sec.connect();
      const n = await sec.db('t').collection('a').countDocuments({}, { readPreference: 'secondary' });
      gate.ok(n === 1, `the replicated user authenticates on secondary ${i} and reads`);
      await sec.close();
    }
    await authed.close();
  }, { extraArgs: ['--enable-test-commands', '--auth'] });

  await section('checkpoints, large outcomes and a large transaction', 3, async (cl) => {
    const p = await cl.initiate();
    await cl.waitConverged();
    const c = await cl.client();
    const col = c.db('t').collection('big');
    // ~48 MB through the journal and the WAL redo records: past the 32 MB
    // checkpoint trigger, so the WAL is truncated under the members.
    const pad = 'x'.repeat(4000);
    for (let b = 0; b < 12; b++) {
      await col.insertMany([...Array(1000).keys()].map((i) => ({ _id: b * 1000 + i, pad })), { writeConcern: { w: 'majority' } });
    }
    // One command whose outcome outgrows a journal frame and is flushed in
    // several, and one transaction of many writes, which never splits.
    await c.db('t').collection('wide').insertMany([...Array(3000).keys()].map((i) => ({ _id: i, pad: 'y'.repeat(6000) })),
      { writeConcern: { w: 'majority' } });
    const session = c.startSession();
    await session.withTransaction(async () => {
      await c.db('t').collection('txn').insertMany([...Array(2000).keys()].map((i) => ({ _id: i, v: i })), { session });
    }, { writeConcern: { w: 'majority' } });
    await session.endSession();
    await cl.waitConverged(60000);
    await Promise.all([0, 1, 2].map((i) => cl.kill(i)));
    await Promise.all([0, 1, 2].map((i) => cl.start(i)));
    await cl.waitPrimary(30000);
    await cl.waitConverged(60000);
    for (let i = 0; i < 3; i++) {
      const d = await cl.direct(i);
      const rp = { readPreference: 'secondaryPreferred' };
      const counts = [
        await d.db('t').collection('big').countDocuments({}, rp),
        await d.db('t').collection('wide').countDocuments({}, rp),
        await d.db('t').collection('txn').countDocuments({}, rp),
      ];
      gate.ok(JSON.stringify(counts) === JSON.stringify([12000, 3000, 2000]),
        `member ${i} holds every document after checkpoints and a full restart`, counts);
      await d.close();
    }
  });

  await section('a standalone database is never adopted', 1, async (cl) => {
    await cl.kill(0);
    const dir = path.dirname(cl.dbPath(0));
    fs.rmSync(dir, { recursive: true, force: true });
    fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(cl.dbPath(0), 'not a member');
    const child = spawn(BIN, ['--port', String(cl.ports[0]), '--db', cl.dbPath(0), '--repl-set', 'rs0', '--key-file', cl.keyFile]);
    let out = '';
    child.stderr.on('data', (b) => { out += b; });
    const code = await new Promise((r) => child.on('exit', r));
    gate.ok(code !== 0 && fs.readFileSync(cl.dbPath(0), 'utf8') === 'not a member',
      'an existing --db file is refused and left untouched', { code, out: out.slice(-300) });
  });

  gate.done();
}

// Exit explicitly: a section abandoned by its watchdog can leave driver work
// pending that would otherwise keep the process alive after the verdict.
main().then(() => process.exit(process.exitCode ?? 0)).catch((e) => { console.error(e); process.exit(1); });
