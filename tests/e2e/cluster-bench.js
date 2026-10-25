// What replication costs a write, on one harness (ROADMAP ground rule 1):
// the same insert workload against a standalone server, a one-member set and
// a three-member set on loopback. Prints one line per configuration.
//
//   node tests/e2e/cluster-bench.js [docs]
//
// Sequential single-document inserts measure the per-write path (the cluster
// gate, two fsyncs, and for `majority` a replication round trip); sixteen
// concurrent clients measure what the single gate does to throughput.
'use strict';
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { MongoClient } = require('mongodb');
const { Cluster, BIN, sleep } = require('./cluster-lib');

const DOCS = parseInt(process.argv[2] || '3000', 10);
const CLIENTS = 16;

async function workload(client, label, wc) {
  const db = client.db('bench');
  const seq = db.collection(`seq_${label}`);
  let t0 = process.hrtime.bigint();
  for (let i = 0; i < DOCS; i++) await seq.insertOne({ _id: i, v: i, pad: 'x'.repeat(100) }, { writeConcern: wc });
  const seqMs = Number(process.hrtime.bigint() - t0) / 1e6;
  const par = db.collection(`par_${label}`);
  const per = Math.floor(DOCS / CLIENTS);
  t0 = process.hrtime.bigint();
  await Promise.all([...Array(CLIENTS).keys()].map(async (c) => {
    for (let i = 0; i < per; i++) await par.insertOne({ _id: c * per + i, pad: 'x'.repeat(100) }, { writeConcern: wc });
  }));
  const parMs = Number(process.hrtime.bigint() - t0) / 1e6;
  return { seq: (DOCS / seqMs) * 1000, par: ((per * CLIENTS) / parMs) * 1000 };
}

function line(name, r) {
  console.log(`${name.padEnd(34)} sequential ${r.seq.toFixed(0).padStart(6)} inserts/s   ` +
    `${CLIENTS} clients ${r.par.toFixed(0).padStart(6)} inserts/s`);
}

async function standalone() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mfdb-bench-'));
  const port = 28700;
  const child = spawn(BIN, ['--port', String(port), '--db', path.join(dir, 'db.log'), '--repl-set', 'rs0'], { stdio: 'ignore' });
  try {
    let c;
    for (let t = 0; t < 100; t++) {
      try { c = new MongoClient(`mongodb://127.0.0.1:${port}/?directConnection=true`); await c.connect(); break; } catch (_) { await sleep(50); }
    }
    line('standalone (advertised set of one)', await workload(c, 'standalone', { w: 1 }));
    await c.close();
  } finally {
    child.kill('SIGKILL');
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

async function cluster(size, basePort) {
  const cl = new Cluster({ size, basePort });
  try {
    await cl.startAll();
    await cl.initiate();
    await cl.waitConverged();
    const c = await cl.client();
    line(`cluster of ${size}, w: 1`, await workload(c, `c${size}w1`, { w: 1 }));
    if (size > 1) line(`cluster of ${size}, w: majority`, await workload(c, `c${size}maj`, { w: 'majority' }));
  } finally {
    await cl.close();
  }
}

(async () => {
  console.log(`# ${DOCS} documents per run, ${os.cpus().length} cpus, ${os.platform()} ${os.release()}`);
  await standalone();
  await cluster(1, 28710);
  await cluster(3, 28720);
})().catch((e) => { console.error(e); process.exit(1); });
