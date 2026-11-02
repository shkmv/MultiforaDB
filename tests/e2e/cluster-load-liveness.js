// Quiet-network load regression: bulk writes must not trigger elections.
'use strict';
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const directory = path.resolve(__dirname, '../../.zig-cache/snapshot-scale');
fs.mkdirSync(directory, { recursive: true });
process.env.TMPDIR = directory;
const { Cluster, Gate, BIN } = require('./cluster-lib');
const { BSON } = require('mongodb');
const mib = Number(process.env.LIVENESS_MIB || 256);
const batch_size = Number(process.env.LIVENESS_BATCH || 64);
if (!Number.isSafeInteger(mib) || mib <= 0 || !Number.isSafeInteger(batch_size) ||
    batch_size <= 0 || batch_size > 64) throw new Error('invalid workload');
const report_path = path.resolve(process.env.LIVENESS_REPORT ||
  path.join(directory, `load-liveness-${Date.now()}.json`));
const gate = new Gate('cluster-load-liveness');
const cl = new Cluster({ basePort: Number(process.env.LIVENESS_PORT || 30400),
  extraArgs: ['--ttl-sweep-secs', '0', '--repl-snapshot-threshold', '0',
    '--repl-journal-max', String(Math.max(512, mib * 2) * 1024 * 1024), '--log-level', 'debug'] });
const report = { binary: BIN, binarySha256: hash(BIN), harnessSha256: hash(__filename),
  clusterLibrarySha256: hash(path.join(__dirname, 'cluster-lib.js')),
  mib, batchSize: batch_size, electionTimeoutMs: cl.electionTimeoutMs,
  heartbeatMs: cl.heartbeatMs, fixture: cl.dir, startedAt: new Date().toISOString(),
  batches: [], samples: [], completedRows: 0, status: 'running' };
function hash(filename) { return crypto.createHash('sha256').update(fs.readFileSync(filename)).digest('hex'); }
function document(id) {
  return { _id: id, bucket: id % 31, revision: 0,
    pad: crypto.createHash('shake256', { outputLength: 49152 }).update(id + ':0').digest('base64') };
}
const rows = Math.ceil(mib * 1024 * 1024 / BSON.calculateObjectSize(document(0)));

function sample() {
  const members = cl.procs.map((child) => {
    if (!child) return null;
    try {
      const root = `/proc/${child.pid}`;
      const waits = {};
      for (const tid of fs.readdirSync(root + '/task')) {
        try {
          const name = fs.readFileSync(`${root}/task/${tid}/wchan`, 'utf8').trim();
          waits[name] = (waits[name] || 0) + 1;
        } catch (error) { if (error.code !== 'ENOENT' && error.code !== 'ESRCH') throw error; }
      }
      return { pid: child.pid, waits, descriptors: fs.readdirSync(root + '/fd').length };
    } catch (error) { if (error.code === 'ENOENT' || error.code === 'ESRCH') return null; throw error; }
  });
  if (report.samples.length >= 5000) throw new Error('sampling bound');
  report.samples.push({ at: Date.now(), completedRows: report.completedRows, members });
}

async function main() {
  let sampler;
  try {
    await cl.startAll();
    report.initialPrimary = await cl.initiate();
    const client = await cl.client({ serverSelectionTimeoutMS: 5000, timeoutMS: 10000 });
    const docs = client.db('load_liveness').collection('docs');
    await docs.createIndex({ bucket: 1 }, { name: 'bucket_idx' });
    sample();
    sampler = setInterval(() => { try { sample(); } catch (error) { report.sampleError = error.message; } }, 200);
    for (let first = 0; first < rows; first += batch_size) {
      const batch = Array.from({ length: Math.min(batch_size, rows - first) }, (_, i) => document(first + i));
      const started = performance.now();
      await docs.insertMany(batch, { writeConcern: { w: 'majority', wtimeout: 20000 } });
      report.batches.push(performance.now() - started);
      report.completedRows += batch.length;
      if (report.completedRows % 512 === 0) console.log(`loaded ${report.completedRows}/${rows}`);
    }
    gate.ok(report.completedRows === rows, 'all requested rows acknowledged');
    await cl.waitConverged(30000);
    for (let i = 0; i < 3; i++) {
      const direct = await cl.direct(i);
      try { gate.ok(await direct.db('load_liveness').collection('docs').countDocuments({},
        { readPreference: 'secondaryPreferred' }) === rows, `member ${i}: exact row count`); }
      finally { await direct.close(); }
    }
  } catch (error) {
    report.failure = { code: error.code, message: error.message, stack: error.stack };
    gate.ok(false, 'load completed', error.message);
  } finally {
    clearInterval(sampler);
    report.elections = cl.logs.map((_, i) => (cl.log(i).match(/elected primary/g) || []).length);
    report.rollbacks = cl.logs.map((_, i) => (cl.log(i).match(/rolling back/g) || []).length);
    gate.ok(report.elections.reduce((sum, n) => sum + n, 0) === 1,
      'quiet-network load keeps the initial term', report.elections);
    gate.ok(report.rollbacks.every((n) => n === 0), 'quiet-network load requires no rollback', report.rollbacks);
    gate.ok(!report.sampleError, 'process samples readable', report.sampleError);
    for (let i = 0; i < 3; i++) fs.writeFileSync(report_path + `.member-${i}.log`, cl.log(i));
    await cl.close();
    report.pass = gate.pass; report.fail = gate.fail;
    report.status = gate.fail ? 'failed' : 'complete'; report.endedAt = new Date().toISOString();
    fs.writeFileSync(report_path, JSON.stringify(report, null, 2));
    console.log('report: ' + report_path);
  }
  gate.done();
}
main().catch((error) => { console.error(error); process.exitCode = 1; });
