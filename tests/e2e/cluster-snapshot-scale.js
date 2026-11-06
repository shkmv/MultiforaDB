// Opt-in whole-member snapshot measurements. Default workload: 20 GiB, three
// members, two 50% churn rounds, restart, losing-branch rollback and wiped resync.
'use strict';
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { setTimeout: delay } = require('timers/promises');
const { BSON, Binary, Long, MongoClient } = require('mongodb');

if (process.argv.includes('--help')) {
  console.log('node tests/e2e/cluster-snapshot-scale.js [--size 20g] [--doc-size 64k] ' +
    '[--batch 64] [--members 3] [--journal 48g] [--churn-rounds 2] [--port 29900] ' +
    '[--timeout-ms 1200000] [--reserve 24g] [--binary PATH] [--report PATH] [--keep]\n' +
    '[--automatic]  keep the default retention policy on: automatic jobs run on every\n' +
    '               member, concurrently with each other and with the forced rounds.\n' +
    'Opt-in disk workload; three members by default. Snapshot jobs are forced serially\n' +
    '(plus the automatic ones under --automatic).\n' +
    'A one-member run explicitly omits rollback/resync and does not close those gates.');
  process.exit(0);
}

function size(value) {
  const match = /^(\d+)([kmgt]?)$/i.exec(value);
  if (!match) throw new Error('invalid byte size: ' + value);
  const exponent = match[2] ? 'kmgt'.indexOf(match[2].toLowerCase()) + 1 : 0;
  const result = Number(match[1]) * 1024 ** exponent;
  if (!Number.isSafeInteger(result)) throw new Error('unsafe byte size');
  return result;
}

function options() {
  const opt = { size: '20g', 'doc-size': '64k', batch: '64', members: '3',
    journal: '48g', 'churn-rounds': '2', port: '29900', 'timeout-ms': '1200000',
    reserve: '24g', keep: false, automatic: false };
  for (let i = 2; i < process.argv.length; i++) {
    const name = process.argv[i].replace(/^--/, '');
    if (name === 'keep' || name === 'automatic') { opt[name] = true; continue; }
    if (!(name in opt) && !['binary', 'report'].includes(name)) {
      throw new Error('unknown option ' + name);
    }
    if (process.argv[i] === name || !process.argv[i + 1]) throw new Error('missing option value');
    opt[name] = process.argv[++i];
  }
  for (const key of ['size', 'doc-size', 'journal', 'reserve']) opt[key] = size(opt[key]);
  for (const key of ['batch', 'members', 'churn-rounds', 'port', 'timeout-ms']) {
    opt[key] = Number(opt[key]);
    if (!Number.isSafeInteger(opt[key]) || opt[key] <= 0) throw new Error('invalid ' + key);
  }
  if (![1, 3].includes(opt.members) || opt.size < 1024 * 1024 || opt['doc-size'] < 1024 ||
    opt.batch * (opt['doc-size'] + 1024) > 8 * 1024 * 1024 ||
    opt.journal < opt.size * 2 + 68 * 1024 * 1024) throw new Error('unsafe workload bounds');
  return opt;
}

const opt = options();
const cancellation = new AbortController();
const { signal } = cancellation;
const sleep = (ms) => delay(ms, undefined, { signal });
if (opt.binary) process.env.MULTIFORADB_BIN = path.resolve(opt.binary);
if (opt.keep) process.env.KEEP_CLUSTER = '1';
const disk_root = path.resolve(__dirname, '../../.zig-cache/snapshot-scale');
fs.mkdirSync(disk_root, { recursive: true });
process.env.TMPDIR = disk_root;
const { Cluster, Gate, BIN } = require('./cluster-lib');
const { journal, inspect_member } = require('./snapshot-metrics');
const { HistoryLease } = require('./snapshot-history-lease');
const gate = new Gate('cluster-snapshot-scale');

class ScaleCluster extends Cluster {
  async direct(i, timeout = 5000) {
    return connect_owned(`mongodb://${this.credentials}${this.host(i)}/` +
      '?directConnection=true&authSource=admin',
    { serverSelectionTimeoutMS: timeout, connectTimeoutMS: timeout });
  }

  async client(opts = {}) {
    const hosts = this.ports.map((_, i) => this.host(i)).join(',');
    const c = await connect_owned(`mongodb://${this.credentials}${hosts}/` +
      `?replicaSet=${this.name}&authSource=admin`,
    { serverSelectionTimeoutMS: 15000, heartbeatFrequencyMS: 500, ...opts });
    this.clients.push(c);
    return c;
  }

  async waitListening(i) {
    const deadline = Date.now() + opt['timeout-ms'];
    while (Date.now() < deadline) {
      healthy();
      if (!this.procs[i]) throw new Error(`member ${i} exited during opening:\n` + this.log(i));
      let client;
      try {
        client = await this.direct(i, 1000);
        await client.db('admin').command({ ping: 1 }, { signal });
        return;
      } catch (_) { await sleep(100); }
      finally { if (client) await client.close(); }
    }
    throw new Error(`member ${i} opening deadline exceeded`);
  }

  async waitPrimary(timeout_ms = opt['timeout-ms'], except = -1) {
    const deadline = Date.now() + timeout_ms;
    while (Date.now() < deadline) {
      healthy();
      try { return await super.waitPrimary(Math.min(2000, deadline - Date.now()), except); }
      catch (error) { if (Date.now() >= deadline) throw error; }
    }
    throw new Error('primary deadline exceeded');
  }

  async waitConverged(timeout_ms = opt['timeout-ms']) {
    const deadline = Date.now() + timeout_ms;
    while (Date.now() < deadline) {
      healthy();
      try { return await super.waitConverged(Math.min(2000, deadline - Date.now())); }
      catch (error) { if (Date.now() >= deadline) throw error; }
    }
    throw new Error('convergence deadline exceeded');
  }
}

const cl = new ScaleCluster({ size: opt.members, basePort: opt.port,
  extraArgs: ['--enable-test-commands', '--ttl-sweep-secs', '0',
    '--repl-journal-max', String(opt.journal),
    ...(opt.automatic ? [] : ['--repl-snapshot-threshold', '0'])] });
const report_path = path.resolve(opt.report || path.join(disk_root, `report-${Date.now()}.json`));
const report = { date: new Date().toISOString(), options: opt, fixture: cl.dir,
  runtime: { node: process.version, mongodb: require('mongodb/package.json').version,
    platform: process.platform, arch: process.arch },
  pid: process.pid, runStatus: 'running',
  processStartTicks: fs.readFileSync('/proc/self/stat', 'utf8').split(') ')[1].split(' ')[19],
  harnessSha256: crypto.createHash('sha256').update(fs.readFileSync(__filename)).digest('hex'),
  clusterLibrarySha256: crypto.createHash('sha256')
    .update(fs.readFileSync(path.join(__dirname, 'cluster-lib.js'))).digest('hex'),
  metricsSha256: crypto.createHash('sha256')
    .update(fs.readFileSync(path.join(__dirname, 'snapshot-metrics.js'))).digest('hex'),
  historyLeaseSha256: crypto.createHash('sha256')
    .update(fs.readFileSync(path.join(__dirname, 'snapshot-history-lease.js'))).digest('hex'),
  binary: BIN, binarySha256: crypto.createHash('sha256').update(fs.readFileSync(BIN)).digest('hex'),
  scope: { automaticRetention: false, concurrentSnapshotJobs: 1,
    tensOfGiB: opt.size >= 20 * 1024 ** 3, members: cl.size },
  phases: [], samples: [], peakMembers: [], peakTotal: {}, failure: null };
const rows = Math.ceil(opt.size / BSON.calculateObjectSize(document(0, 0)));
let phase_name = 'opening';
let sample_count = 0;
let sampler, sample_error, last_progress = 0;
let client, fixture, history_lease;
let current_revision = 0;
let report_queue = Promise.resolve();

function checkpoint_report() {
  fs.mkdirSync(path.dirname(report_path), { recursive: true });
  const value = JSON.stringify(report, null, 2);
  report_queue = report_queue.then(async () => {
    await fs.promises.writeFile(report_path + '.pending', value);
    await fs.promises.rename(report_path + '.pending', report_path);
  });
  report_queue.catch(abort_run);
  return report_queue;
}

function flatten(value) {
  const result = {};
  const pending = [{ value, prefix: '' }];
  let count = 0;
  while (pending.length) {
    if (++count > 1000) throw new Error('metric field inventory bound');
    const current = pending.pop();
    for (const [name, child] of Object.entries(current.value)) {
      if (typeof child === 'number') result[current.prefix + name] = child;
      else if (child && typeof child === 'object') {
        pending.push({ value: child, prefix: current.prefix + name + '.' });
      }
    }
  }
  return result;
}

function maxima(target, values) {
  for (const [name, value] of Object.entries(values)) {
    target[name] = Math.max(target[name] || 0, value);
  }
}

function sample() {
  const started = performance.now();
  const members = cl.procs.map((proc, i) =>
    inspect_member(cl.dbPath(i), cl.logs[i], proc && proc.pid));
  const total = { bytes: 0, allocated: 0, unlinkedAllocated: 0, rss: 0 };
  members.forEach((member, i) => {
    report.peakMembers[i] ||= {};
    maxima(report.peakMembers[i], flatten(member));
    total.bytes += member.total.bytes;
    total.allocated += member.total.allocated;
    total.unlinkedAllocated += member.unlinked.allocated;
    total.rss += member.process.VmRSS || 0;
  });
  maxima(report.peakTotal, total);
  const space = fs.statfsSync(cl.dir);
  const free = space.bavail * space.bsize;
  if (free < opt.reserve) throw new Error(`free-space guard: ${free} < ${opt.reserve}`);
  if (history_lease) history_lease.check();
  const entry = { at: Date.now(), phase: phase_name, free, members, total };
  // A 20 GiB lifecycle outlives 20,000 one-second samples: halve the kept series
  // and its rate instead of failing. Peaks above are taken from every sample.
  if (report.samples.length >= 20000) {
    report.samples = report.samples.filter((_, i) => i % 2 === 0);
    report.sampleStride = (report.sampleStride || 1) * 2;
  }
  if (++sample_count % (report.sampleStride || 1) === 0) report.samples.push(entry);
  if (Date.now() - last_progress >= 10000) {
    console.log(JSON.stringify({ phase: phase_name, allocated: total.allocated,
      rss: total.rss, free, bases: members.map((m) => m.base) }));
    last_progress = Date.now();
    checkpoint_report();
  }
  entry.observerSyncMs = performance.now() - started;
  report.observerMaxSyncMs = Math.max(report.observerMaxSyncMs || 0, entry.observerSyncMs);
  return entry;
}

function healthy() { if (sample_error) throw sample_error; }

async function connect_owned(url, options) {
  healthy();
  const c = new MongoClient(url, options);
  const close = c.close.bind(c);
  c.close = async (...args) => {
    const pending = close(...args);
    if (!signal.aborted) return pending;
    let timer;
    try {
      const closed = await Promise.race([pending.then(() => true, () => false),
        new Promise((resolve) => { timer = setTimeout(() => resolve(false), 1000); })]);
      if (!closed) report.cleanupTimeouts = (report.cleanupTimeouts || 0) + 1;
    } finally { clearTimeout(timer); }
  };
  const abort = () => { c.close().catch(() => {}); };
  signal.addEventListener('abort', abort, { once: true });
  try {
    signal.throwIfAborted();
    await c.connect();
    signal.throwIfAborted();
    return c;
  } catch (error) {
    await c.close();
    throw error;
  } finally { signal.removeEventListener('abort', abort); }
}

function abort_run(error) {
  if (report.abort) return;
  sample_error ||= error;
  report.abort = { at: Date.now(), phase: phase_name, reason: sample_error.message };
  // Cancel driver selection and socket waits, including the foreground probe
  // awaited by a phase's finally. Killing servers alone leaves that wait alive.
  cancellation.abort(sample_error);
  for (const proc of cl.procs) if (proc) proc.kill('SIGKILL');
}

async function preserve_failure_logs() {
  const directory = report_path + '.logs';
  try {
    await fs.promises.mkdir(directory);
    report.failureLogs = [];
    for (let i = 0; i < cl.size; i++) {
      const filename = path.join(directory, `member-${i}.log`);
      try {
        await fs.promises.copyFile(cl.logs[i], filename, fs.constants.COPYFILE_EXCL);
        const hash = crypto.createHash('sha256');
        for await (const chunk of fs.createReadStream(filename)) hash.update(chunk);
        report.failureLogs.push({ member: i, path: filename,
          bytes: (await fs.promises.stat(filename)).size, sha256: hash.digest('hex') });
      } catch (error) { report.failureLogs.push({ member: i, error: error.message }); }
    }
  } catch (error) { report.failureLogError = error.message; }
}

async function until(fn, description) {
  const deadline = Date.now() + opt['timeout-ms'];
  while (Date.now() < deadline) {
    healthy();
    if (await fn()) return;
    await sleep(100);
  }
  throw new Error(description + ': deadline exceeded');
}

async function phase(name, run) {
  phase_name = name;
  const entry = { name, started: Date.now() };
  report.phases.push(entry);
  try { await run(entry); healthy(); }
  finally { entry.elapsedMs = Date.now() - entry.started; await checkpoint_report(); }
  entry.engine = await engine_stats();
  entry.settled = sample();
  console.log('phase complete: ' + JSON.stringify({ name, elapsedMs: entry.elapsedMs }));
}

function latency(values) {
  const sorted = values.slice().sort((a, b) => a - b);
  return { count: sorted.length, p50: sorted[Math.floor(sorted.length / 2)],
    p95: sorted[Math.floor(sorted.length * 0.95)], max: sorted[sorted.length - 1] };
}

function document(id, revision) {
  return { _id: id, bucket: id % 31, revision,
    pad: crypto.createHash('shake256', { outputLength: Math.ceil(opt['doc-size'] * 3 / 4) })
      .update(id + ':' + revision).digest('base64') };
}

async function failpoint(i, name, mode) {
  const direct = await cl.direct(i);
  try { await direct.db('admin').command({ configureFailPoint: name, mode }, { signal }); }
  finally { await direct.close(); }
}

function probe(label) {
  const started = performance.now();
  let stop = false;
  const values = [];
  const result = { label, completed: 0, errors: [] };
  const work = (async () => {
    while (!stop) {
      const at = performance.now();
      try {
        await client.db('scale').collection('counter').updateOne({ _id: 1 }, { $inc: { n: 1 } },
          { signal, upsert: true, writeConcern: { w: 'majority', wtimeout: 20000 } });
        result.completed++;
        values.push(performance.now() - at);
      } catch (error) {
        result.errors.push({ code: error.code, message: error.message });
        if (result.errors.length > 100) throw error;
      }
      if (values.length > 200000) throw new Error('probe sample bound');
      healthy();
      await sleep(20);
    }
  })();
  // The task is awaited by finish even when another phase step fails.
  work.catch(() => {});
  return { finish: async () => {
    stop = true;
    await work;
    result.elapsedMs = performance.now() - started;
    result.operationsPerSecond = result.completed * 1000 / result.elapsedMs;
    result.latencyMs = latency(values);
    return result;
  } };
}

async function baseline(entry) {
  const writer = probe(phase_name);
  try { await sleep(10000); }
  finally { entry.foreground = await writer.finish(); }
  gate.ok(entry.foreground.completed > 0, 'foreground baseline completes majority writes');
}

async function engine_stats() {
  const values = [];
  for (let i = 0; i < cl.size; i++) {
    const direct = await cl.direct(i);
    try {
      const status = await direct.db('admin').command({ serverStatus: 1 }, { signal });
      const collection = await direct.db('scale').command({ collStats: 'docs' }, { signal });
      values.push({ member: i, multifora: status.multifora, collection: {
        count: collection.count, size: collection.size, storageSize: collection.storageSize,
        totalIndexSize: collection.totalIndexSize } });
    } finally { await direct.close(); }
  }
  return values;
}

async function seed_history() {
  const primary = await cl.waitPrimary(opt['timeout-ms']);
  const history = client.db('scale').collection('history');
  await history.insertOne({ _id: 1, n: 0 }, { signal, writeConcern: { w: 'majority' } });
  const retry = { findAndModify: 'history', query: { _id: 1 }, update: { $inc: { n: 1 } },
    new: true, lsid: { id: new Binary(crypto.randomBytes(16), 4) },
    txnNumber: Long.fromNumber(4), stmtId: 3, writeConcern: { w: 'majority' } };
  gate.ok((await cl.raw(primary, 'scale', retry)).value.n === 1, 'seed retry executes once');
  const lsid = { id: new Binary(crypto.randomBytes(16), 4) };
  await cl.raw(primary, 'scale', { insert: 'history', documents: [{ _id: 2 }],
    lsid, txnNumber: Long.fromNumber(7), startTransaction: true, autocommit: false });
  const commit = { commitTransaction: 1, lsid, txnNumber: Long.fromNumber(7),
    autocommit: false, writeConcern: { w: 'majority' } };
  await cl.raw(primary, 'admin', commit);
  await client.db('admin').command({ createUser: 'scaleRoot', pwd: 'scale-pass', roles: ['root'],
    writeConcern: { w: 'majority' } }, { signal });
  await client.db('admin').command({ createUser: 'scaleReader', pwd: 'scale-read',
    roles: [{ role: 'read', db: 'scale' }], writeConcern: { w: 'majority' } }, { signal });
  return { retry, commit };
}

async function load(entry) {
  const collection = client.db('scale').collection('docs');
  await collection.createIndex({ bucket: 1 }, { signal, name: 'bucket_idx' });
  const values = [];
  let bytes = 0;
  for (let first = 0; first < rows; first += opt.batch) {
    healthy();
    const batch = Array.from({ length: Math.min(opt.batch, rows - first) },
      (_, i) => document(first + i, 0));
    const at = performance.now();
    await collection.insertMany(batch, { signal, writeConcern: { w: 'majority', wtimeout: 20000 } });
    values.push(performance.now() - at);
    bytes += batch.reduce((sum, doc) => sum + BSON.calculateObjectSize(doc), 0);
    entry.completedRows = first + batch.length;
  }
  entry.bsonBytes = bytes;
  entry.batchLatencyMs = latency(values);
  gate.ok(bytes >= opt.size, 'loaded BSON bytes reach the requested live-data size', bytes);
  await cl.waitConverged(opt['timeout-ms']);
}

async function compact_member(i) {
  const before = journal(cl.dbPath(i), true);
  await until(() => {
    const selected = journal(cl.dbPath(i));
    const voter = fs.readFileSync(path.join(selected.directory, 'replication.state'));
    return voter.readBigUInt64LE(80) >= BigInt(before.tail);
  }, 'durable nomination');
  const at = performance.now();
  await failpoint(i, 'mfSnapshotNow', { times: 1 });
  await until(() => BigInt(journal(cl.dbPath(i)).base) >= BigInt(before.tail) &&
    BigInt(journal(cl.dbPath(i)).base) > BigInt(before.base), 'snapshot publication');
  const result = { member: i, elapsedMs: performance.now() - at,
    from: before.base, to: journal(cl.dbPath(i)).base };
  gate.ok(BigInt(result.to) > BigInt(result.from), `member ${i}: retired a committed prefix`);
  return result;
}

async function compact_all(entry) {
  const writer = probe(phase_name);
  entry.creation = [];
  try {
    for (let i = 0; i < cl.size; i++) entry.creation.push(await compact_member(i));
  } catch (error) {
    abort_run(error);
    throw error;
  } finally { entry.foreground = await writer.finish(); }
  gate.ok(entry.foreground.completed > 0, 'majority writes complete during snapshot creation');
  await cl.waitConverged(opt['timeout-ms']);
  await sleep(2000);
}

async function verify(label) {
  for (let i = 0; i < cl.size; i++) {
    const direct = await cl.direct(i);
    try {
      const collection = direct.db('scale').collection('docs');
      const found = await collection.aggregate([{ $group: { _id: null,
        n: { $sum: 1 }, ids: { $sum: '$_id' }, first: { $min: '$_id' }, last: { $max: '$_id' },
        revisions: { $sum: '$revision' }, buckets: { $sum: '$bucket' } } }],
      { signal, readPreference: 'secondaryPreferred' }).toArray();
      const buckets = Math.floor(rows / 31) * 465 + (rows % 31) * (rows % 31 - 1) / 2;
      gate.ok(found.length === 1 && Number(found[0].n) === rows &&
        Number(found[0].ids) === rows * (rows - 1) / 2 && Number(found[0].first) === 0 &&
        Number(found[0].last) === rows - 1 && Number(found[0].buckets) === buckets &&
        Number(found[0].revisions) === Math.floor(rows / 2) * current_revision,
      `${label} member ${i}: count, id bounds, revision and bucket sums`);
      const indexes = await collection.listIndexes({ signal, readPreference: 'secondaryPreferred' })
        .toArray();
      gate.ok(indexes.some((value) => value.name === 'bucket_idx'), `${label} member ${i}: index`);
      for (const id of [0, Math.floor(rows / 2), rows - 1]) {
        const doc = await collection.findOne({ _id: id }, { signal, readPreference: 'secondaryPreferred' });
        gate.ok(doc && doc.pad === document(id, doc.revision).pad,
          `${label} member ${i}: sampled payload ${id}`);
      }
    } finally { await direct.close(); }
  }
}

async function churn(entry) {
  const collection = client.db('scale').collection('docs');
  const half = Math.floor(rows / 2);
  const values = [];
  for (let revision = 1; revision <= opt['churn-rounds']; revision++) {
    for (let first = 0; first < half; first += opt.batch) {
      healthy();
      const count = Math.min(opt.batch, half - first);
      const at = performance.now();
      const removed = await collection.deleteMany({ _id: { $gte: first, $lt: first + count } },
        { signal, writeConcern: { w: 'majority', wtimeout: 20000 } });
      if (removed.deletedCount !== count) throw new Error('churn delete count mismatch');
      const docs = Array.from({ length: count }, (_, i) => document(first + i, revision));
      await collection.insertMany(docs,
        { signal, writeConcern: { w: 'majority', wtimeout: 20000 } });
      values.push(performance.now() - at);
      entry.completedReplacementRows = (revision - 1) * half + first + count;
    }
    current_revision = revision;
    await cl.waitConverged(opt['timeout-ms']);
  }
  entry.batchLatencyMs = latency(values);
}

async function restart(entry) {
  const before = cl.procs.map((_, i) => journal(cl.dbPath(i)).generation);
  await client.close();
  await Promise.all(cl.procs.map((_, i) => cl.kill(i)));
  const at = performance.now();
  await cl.startAll();
  await cl.waitPrimary(opt['timeout-ms']);
  await cl.waitConverged(opt['timeout-ms']);
  entry.openMs = performance.now() - at;
  entry.generations = before.map((value, i) =>
    ({ member: i, before: value, after: journal(cl.dbPath(i)).generation }));
  client = await cl.client({ serverSelectionTimeoutMS: opt['timeout-ms'] });
  await verify('restart');
  await verify_history('restart');
}

async function verify_history(label, member) {
  const primary = member === undefined ? await cl.waitPrimary() : member;
  const retry = await cl.raw(primary, 'scale', fixture.retry);
  const commit = await cl.raw(primary, 'admin', fixture.commit);
  gate.ok(retry.value.n === 1, `${label}: exact retry reply retained`);
  gate.ok(commit.ok === 1, `${label}: committed transaction reply retained`);
  const result = await cl.raw(primary, 'scale',
    { find: 'history', filter: { _id: 1 }, limit: 1 });
  gate.ok(result.cursor.firstBatch[0]?.n === 1, `${label}: retry never executed a second time`);
}

async function rollback(entry) {
  const losing = await cl.waitPrimary();
  const others = [0, 1, 2].filter((i) => i !== losing);
  for (const i of others) await failpoint(i, 'stopReplProducer', 'alwaysOn');
  await cl.raw(losing, 'scale', { insert: 'branch', documents: [{ _id: 'losing' }],
    writeConcern: { w: 1 } });
  await cl.kill(losing);
  for (const i of others) await failpoint(i, 'stopReplProducer', 'off');
  await cl.waitPrimary(opt['timeout-ms'], losing);
  await client.db('scale').collection('branch').insertOne({ _id: 'winning' },
    { signal, writeConcern: { w: 'majority' } });
  const writer = probe('rollback');
  const at = performance.now();
  try { await cl.start(losing); await cl.waitConverged(opt['timeout-ms']); }
  catch (error) { abort_run(error); throw error; }
  finally { entry.foreground = await writer.finish(); }
  entry.rebuildMs = performance.now() - at;
  gate.ok(cl.log(losing).includes('rollback complete'),
    'losing branch rebuilt from image plus tail');
  for (let i = 0; i < cl.size; i++) {
    const direct = await cl.direct(i);
    try {
      const values = await direct.db('scale').collection('branch').find({},
        { signal, readPreference: 'secondaryPreferred' }).toArray();
      gate.ok(values.length === 1 && values[0]._id === 'winning',
        `member ${i}: winning branch only`);
    } finally { await direct.close(); }
  }
  await verify('rollback');
  await verify_history('rollback');
}

async function resync(entry) {
  const primary = await cl.waitPrimary();
  const target = (primary + 1) % cl.size;
  await cl.kill(target);
  const paths = [cl.dbPath(target), cl.dbPath(target) + '.data', cl.dbPath(target) + '.repl'];
  for (const filename of paths) {
    fs.rmSync(filename, { recursive: true, force: true });
  }
  const writer = probe('resync');
  const at = performance.now();
  try { await cl.start(target); await cl.waitConverged(opt['timeout-ms']); }
  catch (error) { abort_run(error); throw error; }
  finally { entry.foreground = await writer.finish(); }
  entry.installAndCatchupMs = performance.now() - at;
  entry.target = target;
  gate.ok(BigInt(journal(cl.dbPath(target)).base) > 0n,
    'wiped member installs a nonzero image base');
  gate.ok(entry.foreground.completed > 0, 'majority writes complete during wiped resync');
  await verify('resync');
  // Execute the retry on the restored member itself. Reading data through the
  // old primary cannot prove that the receiver installed its session history.
  const blocked = [0, 1, 2].find((i) => i !== primary && i !== target);
  await cl.raw(blocked, 'admin', { replSetFreeze: 60 });
  try {
    await cl.raw(primary, 'admin', { replSetStepDown: 60, secondaryCatchUpPeriodSecs: 5 });
    await until(async () => (await cl.hello(target)).isWritablePrimary,
      'resynced member becomes primary');
    await cl.waitConverged(opt['timeout-ms']);
    entry.historyCheckedOnPromotedMember = target;
    await verify_history('promoted resync receiver', target);
  } finally {
    for (const i of [primary, blocked]) {
      await cl.raw(i, 'admin', { replSetFreeze: 0 });
    }
  }
}

async function authentication() {
  await client.close();
  await Promise.all(cl.procs.map((_, i) => cl.kill(i)));
  cl.extraArgs.push('--auth');
  cl.credentials = 'scaleRoot:scale-pass@';
  await cl.startAll();
  await cl.waitConverged(opt['timeout-ms']);
  client = await cl.client({ serverSelectionTimeoutMS: opt['timeout-ms'] });
  const primary = await cl.waitPrimary();
  const reader = await connect_owned(`mongodb://scaleReader:scale-read@${cl.host(primary)}/` +
    '?directConnection=true&authSource=admin', { serverSelectionTimeoutMS: opt['timeout-ms'] });
  try {
    gate.ok(await reader.db('scale').collection('docs').countDocuments({}, { signal }) === rows,
      'received credentials and read grant survive authenticated restart');
    await gate.throws(() => reader.db('scale').collection('docs').insertOne({ _id: 'forbidden' }, { signal }),
      (error) => error.code === 13, 'received read grant still refuses writes');
  } finally { await reader.close(); }
}

async function main() {
  console.log('scale report: ' + report_path);
  try {
    sample();
    sampler = setInterval(() => {
      try { sample(); }
      catch (error) {
        abort_run(error);
      }
    }, 1000);
    await cl.startAll();
    await cl.initiate();
    client = await cl.client({ serverSelectionTimeoutMS: opt['timeout-ms'] });
    fixture = await seed_history();
    const primary = await cl.waitPrimary();
    const hello = await cl.hello(primary);
    history_lease = new HistoryLease(cl, fixture,
      hello.logicalSessionTimeoutMinutes * 60000, signal, abort_run);
    report.historyLease = history_lease.record;
    await history_lease.renew();
    history_lease.start();
    await phase('load', load);
    await verify('loaded');
    await phase('first foreground baseline', baseline);
    await phase('first snapshots', compact_all);
    await phase('50% churn', churn);
    await phase('post-churn foreground baseline', baseline);
    await phase('post-churn snapshots', compact_all);
    await phase('restart', restart);
    if (cl.size === 3) {
      await phase('rollback', rollback);
      await phase('wiped resync', resync);
    } else report.omitted = ['multi-member rollback', 'snapshot transfer/resync'];
    // Raw sessions use unauthenticated wire commands. Authentication has its
    // own credential/grant assertions after all history checks have completed.
    await history_lease.stop();
    await phase('authentication restart', authentication);
    healthy();
  } catch (error) {
    const cause = sample_error || error;
    report.failure = cause.stack || String(cause);
    gate.ok(false, 'scale scenarios completed', report.failure);
    for (let i = 0; i < cl.size; i++) console.log(`member ${i}:\n` +
      cl.log(i).split('\n').slice(-30).join('\n'));
  } finally {
    clearInterval(sampler);
    if (history_lease) {
      history_lease.stopper.abort();
      if (history_lease.work) await history_lease.work.catch(() => {});
    }
    if (gate.fail) abort_run(new Error('scale assertions failed'));
    // Kept on success too: the members' own timing lines are part of the evidence.
    await Promise.all(cl.procs.map((_, i) => cl.kill(i)));
    await preserve_failure_logs();
    await cl.close();
    report.pass = gate.pass;
    report.fail = gate.fail;
    report.runStatus = report.fail ? 'failed' : 'complete';
    report.endedAt = new Date().toISOString();
    await checkpoint_report();
  }
  gate.done();
  // Driver disposal may itself wait for an endSessions selection. All children
  // are reaped, owned files handled and the report/logs saved before this exit.
  if (report.cleanupTimeouts) process.stdout.write('', () => process.exit(1));
}

process.on('SIGTERM', () => abort_run(new Error('harness received SIGTERM')));
process.on('SIGINT', () => abort_run(new Error('harness received SIGINT')));
main().catch((error) => { console.error(error); process.exitCode = 1; });
