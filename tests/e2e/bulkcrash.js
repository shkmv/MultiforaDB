// Large inserts and dropped space, under kill -9. Self-contained:
//
//   node tests/e2e/bulkcrash.js            # against zig-out/bin/multiforadb
//   MFDB_BIN=path/to/safe/multiforadb node tests/e2e/bulkcrash.js
//
// Run it against a ReleaseSafe build too (`zig build -Doptimize=safe -p DIR`):
// there the published image is hardware read-only, so a store into it is a
// crash rather than a silent corruption.
//
// Part 1, the two-phase insert (`db.Engine.InsertBatch`): four writers load
// batches above its megabyte threshold, with incompressible payloads so the log
// fills and checkpoints publish *between* a batch's two phases, into
// collections carrying a secondary index. Each cycle kills the server -- every
// other cycle after quiescing and checking the live index first -- reopens, and
// requires every acknowledged document present, intact, contiguous and found by
// both `_id` and the index.
//
// Part 2, staged multi-updates: `updateMany` over 200 indexed documents beside
// an incompressible filler, killed every cycle; every document must hold the
// acknowledged count or one more, and the index must agree.
//
// Part 3, reclaim after a drop (`Pager.punch_free`): dropping a large
// collection must give its space back at once, and the surviving collection
// must outlive kill -9, a refill into the reclaimed space, and kill -9 again.
//
// Env:  BULKCRASH_PORT    listen port (default 27233)
//       BULKCRASH_CYCLES  kill cycles in part 1 (default 4)
//       MFDB_BIN          server binary
const { MongoClient } = require('mongodb');
const { spawn, execSync } = require('child_process');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const PORT = Number(process.env.BULKCRASH_PORT || 27233);
const BIN = process.env.MFDB_BIN || path.resolve(__dirname, '../../zig-out/bin/multiforadb');
const CYCLES = Number(process.env.BULKCRASH_CYCLES || 4);
const DIR = path.resolve(__dirname, '../../.zig-cache/bulkcrash');
const URL = `mongodb://127.0.0.1:${PORT}/?directConnection=true`;

let fails = 0;
const check = (name, ok, got) => {
  if (!ok) { console.log(`  FAIL ${name} ${JSON.stringify(got)}`); fails++; }
};

let srv;
let died = null;
async function start(db) {
  died = null;
  let err = '';
  srv = spawn(BIN, ['--port', String(PORT), '--db', db], { stdio: ['ignore', 'ignore', 'pipe'] });
  srv.stderr.on('data', (d) => { err += d; });
  srv.on('exit', (code, sig) => { died = { code, sig, err: err.slice(-3000) }; });
  for (let i = 0; i < 300; i++) {
    try {
      const c = new MongoClient(URL, { serverSelectionTimeoutMS: 300 });
      await c.connect();
      return c;
    } catch { await new Promise((r) => setTimeout(r, 100)); }
  }
  throw new Error(`server never answered: ${JSON.stringify(died)}`);
}
const kill = () => new Promise((r) => { if (died) return r(); srv.on('exit', r); srv.kill('SIGKILL'); });
const crashed = () => died && died.sig !== 'SIGKILL';

const WRITERS = 4, BATCH = 100, SIZE = 12000;
// Deterministic per document, plus a random tail so nothing compresses.
function body(w, n) {
  const h = crypto.createHash('sha256').update(`${w}:${n}`).digest('base64');
  return h.repeat(Math.ceil(SIZE / h.length)).slice(0, SIZE - 64) + crypto.randomBytes(24).toString('base64');
}
const tag = (s) => crypto.createHash('md5').update(s).digest('hex');

async function verify(c, w, durable) {
  const coll = c.db('s').collection('w' + w);
  const ds = await coll.find({}).sort({ _id: 1 }).toArray();
  check(`w${w}: every acknowledged document survived`, ds.length >= durable, [ds.length, durable]);
  let bad = 0;
  ds.forEach((d, i) => { if (d._id !== i || d.t !== tag(d.b) || d.b.length !== SIZE - 32) bad++; });
  check(`w${w}: contiguous and intact`, bad === 0, bad);
  let viaK = 0;
  for (let k = 0; k < 7; k++) viaK += await coll.countDocuments({ k });
  check(`w${w}: the index finds every document`, viaK === ds.length, [viaK, ds.length]);
  if (ds.length) {
    const probe = Math.floor(Math.random() * ds.length);
    check(`w${w}: _id lookup`, (await coll.findOne({ _id: probe }))?.t === ds[probe].t, probe);
  }
  return ds.length;
}

async function two_phase() {
  const db = path.join(DIR, 'bulk.log');
  let c = await start(db);
  for (let w = 0; w < WRITERS; w++) await c.db('s').collection('w' + w).createIndex({ k: 1 });
  const acked = new Array(WRITERS).fill(0);
  for (let cycle = 0; cycle < CYCLES && !crashed(); cycle++) {
    let stop = false;
    const writer = async (w) => {
      const coll = c.db('s').collection('w' + w);
      while (!stop) {
        const docs = [];
        for (let i = 0; i < BATCH; i++) {
          const n = acked[w] + i;
          const b = body(w, n);
          docs.push({ _id: n, k: n % 7, t: tag(b), b });
        }
        try {
          await coll.insertMany(docs, { ordered: true, writeConcern: { w: 1, j: true } });
          acked[w] += BATCH;
        } catch { return; }
      }
    };
    const ws = [];
    for (let w = 0; w < WRITERS; w++) ws.push(writer(w));
    await new Promise((r) => setTimeout(r, 2500 + Math.random() * 2500));
    stop = true;
    if (cycle % 2 === 1) {
      await Promise.allSettled(ws);
      for (let w = 0; w < WRITERS; w++) await verify(c, w, acked[w]);
    }
    await kill();
    await Promise.allSettled(ws);
    try { await c.close(); } catch {}
    if (crashed()) break;
    c = await start(db);
    for (let w = 0; w < WRITERS; w++) acked[w] = await verify(c, w, acked[w]);
    console.log(`  cycle ${cycle}: ${acked.join(' ')} documents`);
  }
  check('the server never crashed on its own', !crashed(), died);
  try { await c.close(); } catch {}
  await kill();
}

async function staged_updates() {
  const db = path.join(DIR, 'update.log');
  const DOCS = 200;
  const pay = (i) => crypto.createHash('sha256').update(`u${i}`).digest('hex').repeat(190);
  let c = await start(db);
  const coll = () => c.db('u').collection('docs');
  const docs = [];
  for (let i = 0; i < DOCS; i++) docs.push({ _id: i, n: 0, p: pay(i) });
  await coll().insertMany(docs, { writeConcern: { w: 1, j: true } });
  await coll().createIndex({ n: 1 });
  let acked = 0;
  for (let cycle = 0; cycle < CYCLES && !crashed(); cycle++) {
    let stop = false;
    const updater = (async () => {
      while (!stop) {
        try {
          await coll().updateMany({}, { $inc: { n: 1 } }, { writeConcern: { w: 1, j: true } });
          acked += 1;
        } catch { return; }
      }
    })();
    // Incompressible inserts beside it, so checkpoints land between phases.
    const filler = (async () => {
      for (let i = 0; !stop; i++) {
        const f = [];
        for (let j = 0; j < 50; j++) f.push({ b: crypto.randomBytes(9000).toString('base64') });
        try { await c.db('u').collection('fill').insertMany(f); } catch { return; }
      }
    })();
    await new Promise((r) => setTimeout(r, 2000 + Math.random() * 2000));
    stop = true;
    await kill();
    await Promise.allSettled([updater, filler]);
    try { await c.close(); } catch {}
    if (crashed()) break;
    c = await start(db);
    const ds = await coll().find({}).toArray();
    check('updates: every document survived', ds.length === DOCS, ds.length);
    check('updates: payloads intact', ds.every((d) => d.p === pay(d._id)), 0);
    const ns = ds.map((d) => d.n);
    const lo = Math.min(...ns), hi = Math.max(...ns);
    check('updates: every acknowledged update is durable', lo >= acked, [lo, acked]);
    check('updates: at most one unacknowledged update landed', hi - lo <= 1 && hi <= acked + 1, [lo, hi, acked]);
    let viaIndex = 0;
    for (let v = lo; v <= hi; v++) viaIndex += await coll().countDocuments({ n: v });
    check('updates: the index agrees', viaIndex === DOCS, viaIndex);
    acked = lo;
    console.log(`  cycle ${cycle}: counters ${lo}..${hi}`);
    if (hi !== lo) {
      // Bring every document level, as a client retrying the update would.
      await coll().updateMany({ n: lo }, { $inc: { n: 1 } }, { writeConcern: { w: 1, j: true } });
      acked = hi;
    }
  }
  check('the server never crashed on its own', !crashed(), died);
  try { await c.close(); } catch {}
  await kill();
}

async function drop_reclaim() {
  const db = path.join(DIR, 'drop.log');
  const du = () => Number(execSync(`du -scm ${db}*`).toString().trim().split('\n').pop().split(/\s/)[0]);
  const payload = (n) => String.fromCharCode(97 + (n % 26)).repeat(16000);
  const load = async (coll, from, to) => {
    for (let i = from; i < to; i += 500) {
      const docs = [];
      for (let j = i; j < i + 500; j++) docs.push({ _id: j, n: j, payload: payload(j) });
      await coll.insertMany(docs, { writeConcern: { w: 1, j: true } });
    }
  };
  const intact = async (coll, want) => {
    const ds = await coll.find({}).toArray();
    check(`keep: ${want} documents`, ds.length === want, ds.length);
    check('keep: intact', ds.every((d) => d.payload === payload(d.n)), ds.length);
  };
  let c = await start(db);
  await load(c.db('t').collection('keep'), 0, 20000);
  await load(c.db('t').collection('gone'), 0, 20000);
  const before = du();
  await c.db('t').collection('gone').drop();
  const after = du();
  console.log(`  drop: ${before} MB on disk before, ${after} MB after`);
  check('a drop gives its space back', after < before * 0.7, [before, after]);
  await kill();
  c = await start(db);
  await intact(c.db('t').collection('keep'), 20000);
  check('the dropped documents stay dropped', (await c.db('t').collection('gone').countDocuments({})) === 0);
  await load(c.db('t').collection('keep'), 20000, 30000);
  await kill();
  c = await start(db);
  await intact(c.db('t').collection('keep'), 30000);
  check('the server never crashed on its own', !crashed(), died);
  await c.close();
  await kill();
}

(async () => {
  fs.rmSync(DIR, { recursive: true, force: true });
  fs.mkdirSync(DIR, { recursive: true });
  console.log('-- two-phase insert under checkpoints and kill -9');
  await two_phase();
  console.log('-- staged multi-updates under checkpoints and kill -9');
  await staged_updates();
  console.log('-- reclaim after a drop, under kill -9');
  await drop_reclaim();
  if (!process.env.BULKCRASH_KEEP) fs.rmSync(DIR, { recursive: true, force: true });
  console.log(fails ? `BULKCRASH_FAIL ${fails}` : 'BULKCRASH_OK');
  process.exit(fails ? 1 : 0);
})().catch((e) => {
  console.error(e);
  if (srv) srv.kill('SIGKILL');
  process.exit(1);
});
