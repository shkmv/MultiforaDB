'use strict';
const assert = require('assert/strict');
const { HistoryLease } = require('./snapshot-history-lease');

async function main() {
  let now = 0, aborted;
  const calls = [];
  const fixture = { retry: { tag: 'retry' }, commit: { tag: 'commit' } };
  const cluster = {
    waitPrimary: async () => 2,
    raw: async (primary, db, command) => {
      calls.push({ primary, db, command });
      return command === fixture.retry ? { value: { n: 1 } } : { ok: 1 };
    },
  };
  const controller = new AbortController();
  const lease = new HistoryLease(cluster, fixture, 120, controller.signal,
    (error) => { aborted = error; }, { now: () => now, interval_ms: 20 });
  for (let i = 0; i < 20; i++) { now += 30; await lease.renew(); }
  assert.equal(lease.record.renewed, 20);
  assert.equal(lease.record.maxGapMs, 30);
  assert.equal(calls.length, 40);
  for (let i = 0; i < calls.length; i++) {
    assert.equal(calls[i].primary, 2);
    assert.equal(calls[i].command, i % 2 === 0 ? fixture.retry : fixture.commit);
  }
  now += 61;
  assert.throws(() => lease.check(), /lease budget exceeded/);
  await assert.rejects(() => lease.renew(), /lease budget exceeded/);
  assert.equal(lease.record.renewed, 20, 'a late success must not reset the expired deadline');
  assert.equal(calls.length, 40, 'an expired fixture must not be sent as a new write');

  now = 0;
  const failed = new HistoryLease({ ...cluster,
    raw: async () => ({ value: { n: 2 } }),
  }, fixture, 120, controller.signal, (error) => { aborted = error; },
  { now: () => now, interval_ms: 20 });
  await assert.rejects(() => failed.renew(), /reexecuted/);
  assert.match(aborted.message, /reexecuted/);
  assert.equal(failed.record.renewed, 0);

  const stopped = new HistoryLease(cluster, fixture, 120, controller.signal,
    (error) => { throw error; }, { interval_ms: 20 });
  stopped.start();
  await stopped.stop();
  assert.equal(stopped.record.renewed, 0, 'stop cancels the outstanding timer');
  assert(stopped.record.stoppedAt >= stopped.record.startedAt);
  console.log('HISTORY_LEASE_OK: exact session identities, renewal, expiry, duplicate and timer stop');
}
main().catch((error) => { console.error(error); process.exitCode = 1; });
