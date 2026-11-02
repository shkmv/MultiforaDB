// Known-leader contact stays live while real journal locks block durable writes.
'use strict';
const { Cluster, Gate, sleep } = require('./cluster-lib');
const gate = new Gate('cluster-heartbeat');
const cl = new Cluster({ basePort: 30500, extraArgs: ['--enable-test-commands',
  '--ttl-sweep-secs', '0', '--repl-snapshot-threshold', '0'] });
const point = 'mfReplPauseJournal';
async function configure(i, mode, name = point) {
  const client = await cl.direct(i);
  try { await client.db('admin').command({ configureFailPoint: name, mode }); }
  finally { await client.close(); }
}
async function waitPaused(i, previous, label = 'journal') {
  for (let tries = 0; tries < 250; tries++) {
    const hits = pauses(i, label);
    if (hits > previous) return;
    await sleep(20);
  }
  throw new Error(`member ${i} did not enter the real journal pause`);
}
function pauses(i, label = 'journal') {
  return cl.log(i).split(`replication ${label} paused before sync`).length - 1;
}
async function elections() {
  return Promise.all([0, 1, 2].map(async (i) => (await cl.status(i)).term.toString()));
}
async function main() {
  try {
    await cl.startAll();
    const primary = await cl.initiate();
    await cl.waitConverged();
    const client = await cl.client({ timeoutMS: 15000 });
    const docs = client.db('heartbeat').collection('docs');
    await docs.insertOne({ _id: 'seed' }, { writeConcern: { w: 'majority' } });
    const followers = [0, 1, 2].filter((i) => i !== primary);
    const initial_terms = await elections();
    let settled = false;
    let outcome;
    for (const i of followers) await configure(i, 'alwaysOn');
    const before = followers.map(pauses);
    const pending = docs.insertOne({ _id: 'blocked-followers' },
      { writeConcern: { w: 'majority', wtimeout: 12000 } })
      .then((value) => { settled = true; outcome = { value }; },
        (error) => { settled = true; outcome = { error }; });
    await Promise.all(followers.map((i, n) => waitPaused(i, before[n])));
    await sleep(3200);
    gate.ok((await cl.hello(primary)).isWritablePrimary,
      'primary keeps authority across three election intervals of follower disk delay');
    gate.ok(JSON.stringify(await elections()) === JSON.stringify(initial_terms),
      'paused follower journals do not spend an election term');
    gate.ok(!settled, 'heartbeat contact never satisfies the pending majority write');
    for (const i of followers) await configure(i, 'off');
    await pending;
    gate.ok(!!outcome.value && !outcome.error, 'write acknowledges after durable followers resume',
      outcome.error && outcome.error.message);
    await cl.waitConverged();
    for (let i = 0; i < 3; i++) {
      const direct = await cl.direct(i);
      try { gate.ok(await direct.db('heartbeat').collection('docs').countDocuments(
        { _id: 'blocked-followers' }, { readPreference: 'secondaryPreferred' }) === 1,
      `member ${i}: blocked write is present exactly once`); }
      finally { await direct.close(); }
    }

    const old_pause = pauses(primary);
    await configure(primary, 'alwaysOn');
    settled = false;
    const own_pending = docs.insertOne({ _id: 'blocked-primary' },
      { writeConcern: { w: 'majority', wtimeout: 12000 } })
      .then((value) => { settled = true; outcome = { value }; },
        (error) => { settled = true; outcome = { error }; });
    await waitPaused(primary, old_pause);
    await sleep(3200);
    gate.ok((await cl.hello(primary)).isWritablePrimary,
      'primary journal lock does not block contact with followers');
    gate.ok(JSON.stringify(await elections()) === JSON.stringify(initial_terms),
      'paused primary journal does not spend an election term');
    gate.ok(!settled, 'primary cannot acknowledge before its own journal sync');
    await configure(primary, 'off');
    await own_pending;
    gate.ok(!!outcome.value && !outcome.error, 'primary write completes after its journal resumes',
      outcome.error && outcome.error.message);
    await cl.waitConverged();

    // Force the nomination's actual durable operation to wait while the timer
    // must detect loss of quorum. This avoids depending on nomination scheduling.
    const nomination = 'mfReplPauseNomination';
    const old_nomination = pauses(primary, 'commit nomination');
    await configure(primary, 'alwaysOn', nomination);
    const nomination_write = docs.insertOne({ _id: 'nomination-partition' },
      { writeConcern: { w: 'majority', wtimeout: 12000 } }).catch((error) => ({ error }));
    await waitPaused(primary, old_nomination, 'commit nomination');
    for (const i of followers) cl.pause(i);
    let stepped = false;
    for (let tries = 0; tries < 50; tries++) {
      await sleep(100);
      if (!(await cl.hello(primary)).isWritablePrimary) { stepped = true; break; }
    }
    gate.ok(stepped, 'quorum timer steps down while durable nomination is paused');
    for (const i of followers) cl.resume(i);
    await configure(primary, 'off', nomination);
    await nomination_write;
    await cl.waitPrimary(20000);
    await cl.waitConverged(30000);
    gate.ok(cl.logs.every((_, i) => !cl.log(i).includes('cluster member fenced')),
      'releasing durable nomination after stepdown does not fence a member');
    await gate.throws(() => cl.raw(primary, 'admin', { mfReplHeartbeat: 1, setName: cl.name,
      term: 1, leader: 0 }), (error) => error.code === 13,
    'heartbeat command requires peer authentication');
  } catch (error) {
    gate.ok(false, 'heartbeat lifecycle completed', error.stack);
    for (let i = 0; i < 3; i++) console.log(`member ${i}:\n${cl.log(i).split('\n').slice(-20).join('\n')}`);
  } finally {
    for (let i = 0; i < 3; i++) cl.resume(i);
    await cl.close();
  }
  gate.done();
}
main().catch((error) => { console.error(error); process.exitCode = 1; });
