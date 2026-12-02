// A retryable insert large enough to be journaled in several entries, with
// its leader killed between them. The successor holds the first entries'
// documents; the driver's automatic retry must be answered from their
// statements instead of running them a second time (which answered E11000).
'use strict';
const { Cluster, Gate, sleep } = require('./cluster-lib');
const { BSON } = require('mongodb');
const gate = new Gate('cluster-retry-flush');
const cl = new Cluster({ basePort: 30560, extraArgs: ['--enable-test-commands',
  '--repl-snapshot-threshold', '0'] });
const DOCS = 32;
const PAYLOAD = 'x'.repeat(1024 * 1024);

async function count(i) {
  const c = await cl.direct(i);
  try {
    return await c.db('flush').collection('docs').countDocuments({},
      { readPreference: 'secondaryPreferred' });
  } finally { await c.close(); }
}

// A retryable write whose statements cannot be captured is journaled not at
// all: the client is told to retry, and no successor can run it twice.
async function captureFailure() {
  const lsid = { id: new BSON.UUID() };
  const insert = { insert: 'capture', documents: [{ _id: 'c0' }, { _id: 'c1' }], ordered: true,
    lsid, txnNumber: BSON.Long.fromNumber(1), writeConcern: { w: 'majority' } };
  let primary = await cl.waitPrimary(30000);
  await cl.raw(primary, 'admin', { configureFailPoint: 'mfRetryCaptureFail', mode: { times: 1 } });
  let refused;
  try { await cl.raw(primary, 'flush', insert); } catch (e) { refused = e; }
  gate.ok(refused && refused.code === 11602,
    'a write whose statements were not captured is refused as retryable', refused ? refused.code : 'ok');
  primary = await cl.waitPrimary(60000);
  const first = await cl.raw(primary, 'flush', insert);
  gate.ok(first.n === 2, 'the retry runs the write once', first);
  await cl.waitConverged(60000);
  await cl.kill(primary);
  const next = await cl.waitPrimary(30000, primary);
  let again;
  try { again = await cl.raw(next, 'flush', insert); } catch (e) { again = e; }
  gate.ok(again.n === 2 && !again.writeErrors, 'a successor answers the retry from history',
    again.code ? `${again.code} ${again.message}` : again);
  const c = await cl.direct(next);
  try {
    gate.ok(await c.db('flush').collection('capture').countDocuments() === 2,
      'each document exists once');
  } finally { await c.close(); }
}

async function main() {
  try {
    await cl.startAll();
    const primary = await cl.initiate();
    await cl.waitConverged();
    const client = await cl.client({ retryWrites: true, serverSelectionTimeoutMS: 30000 });
    const docs = client.db('flush').collection('docs');
    await docs.insertOne({ _id: 'seed' }, { writeConcern: { w: 'majority' } });
    await cl.waitConverged();
    const followers = [0, 1, 2].filter((i) => i !== primary);
    const admin = await cl.direct(primary);
    // The insert's first entry is journaled and replicates; the command then waits.
    await admin.db('admin').command({ configureFailPoint: 'mfReplPauseFlush', mode: 'alwaysOn' });
    await admin.close();
    const batch = Array.from({ length: DOCS }, (_, i) => ({ _id: i, payload: PAYLOAD }));
    const pending = docs.insertMany(batch, { writeConcern: { w: 'majority', wtimeout: 60000 } })
      .then((value) => ({ value }), (error) => ({ error }));
    let partial = -1;
    for (let tries = 0; tries < 300 && partial <= 1; tries++) {
      await sleep(50);
      partial = Math.max(...await Promise.all(followers.map(count)));
    }
    gate.ok(partial > 1 && partial < DOCS + 1,
      'a follower holds the first entry of the batch, and only part of it', partial);
    await cl.kill(primary);
    const outcome = await pending;
    gate.ok(!!outcome.value && outcome.value.insertedCount === DOCS,
      'the driver\'s retry on the successor answers the whole batch',
      outcome.error ? `${outcome.error.code} ${outcome.error.message}` : outcome.value);
    const next = await cl.waitPrimary(30000, primary);
    const total = await count(next);
    gate.ok(total === DOCS + 1, 'every document exists exactly once on the successor', total);
    await cl.start(primary);
    await cl.waitConverged(60000);
    gate.ok(await count(primary) === DOCS + 1, 'the killed leader rejoins with the same documents');
    await captureFailure();
  } catch (e) {
    gate.ok(false, 'unexpected error', e && e.stack);
  } finally {
    await cl.close();
    gate.done();
  }
}
main();
