// The soak the churn gate cannot run: **what a long-open transaction costs.**
//
// `reclaim_slabs` refuses to give a slab window back while any snapshot could
// still read a version in it, which is what makes a snapshot read correct
// (`docs/M4_5_MVCC_DESIGN_REVIEW.md` §4). The cost is that a transaction nobody
// commits holds reclamation still -- and "the file grows while one client
// forgets to commit" is the failure a benchmark never sees and an operator
// always does.
//
// This measures it rather than assuming it: churn the same documents with a
// transaction open, then with none, and compare what the file does.
//
//   node tests/e2e/soak-horizon.js [--rounds 8] [--docs 2000] [--doc-size 4k]
//
// It spawns its own server on a fresh database, so it needs nothing running.
const path = require('path');
const fs = require('fs');
const os = require('os');
const { spawn } = require('child_process');
const { MongoClient } = require(path.join(__dirname, 'node_modules', 'mongodb'));

const argv = process.argv.slice(2);
const opt = (n, d) => { const i = argv.indexOf('--' + n); return i < 0 ? d : argv[i + 1]; };
const ROUNDS = parseInt(opt('rounds', '8'), 10);
const DOCS = parseInt(opt('docs', '2000'), 10);
const SIZE = (() => { const s = String(opt('doc-size', '4k')); return s.endsWith('k') ? parseInt(s) * 1024 : parseInt(s); })();
const PORT = parseInt(opt('port', '27033'), 10);
const BIN = path.join(__dirname, '..', '..', 'zig-out', 'bin', 'multiforadb');

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const mb = (b) => (b / (1024 * 1024)).toFixed(1);

function fileBytes(base) {
    let total = 0;
    for (const p of [base, base + '.data']) {
        try { total += fs.statSync(p).size; } catch (e) { /* not there yet */ }
    }
    return total;
}

(async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'soak-horizon-'));
    const dbPath = path.join(dir, 'soak.log');
    const server = spawn(BIN, ['--port', String(PORT), '--db', dbPath, '--compact-threshold', '64m'], { stdio: ['ignore', 'pipe', 'pipe'] });
    let dead = null;
    server.on('exit', (c) => { dead = c; });

    const url = `mongodb://127.0.0.1:${PORT}`;
    let client;
    for (let i = 0; i < 60; i++) {
        try { client = await new MongoClient(url, { serverSelectionTimeoutMS: 500 }).connect(); break; }
        catch (e) { if (dead !== null) { console.log('server died on startup'); process.exit(1); } await sleep(250); }
    }
    const db = client.db('soak');
    const coll = db.collection('c');
    const pad = 'x'.repeat(SIZE);

    // A round is: rewrite every document once. The live set never grows, so
    // everything the file gains past the first round is garbage the engine did
    // or did not reclaim.
    const round = async (r) => {
        const ops = [];
        for (let i = 0; i < DOCS; i++) {
            ops.push({ replaceOne: { filter: { _id: i }, replacement: { _id: i, r, pad }, upsert: true } });
        }
        await coll.bulkWrite(ops, { ordered: false });
    };

    console.log(`docs=${DOCS} doc-size=${SIZE}B rounds=${ROUNDS}  (live set ~${mb(DOCS * SIZE)} MB)`);
    await round(0);
    const base = fileBytes(dbPath);
    console.log(`after load                     file=${mb(base)} MB`);

    // -- with a transaction open the whole time --------------------------------
    const session = client.startSession();
    session.startTransaction();
    // The transaction must actually *read*, so it takes a snapshot: an empty one
    // pins nothing, which would make this measure the wrong thing.
    await coll.find({ _id: 0 }, { session }).toArray();
    for (let r = 1; r <= ROUNDS; r++) await round(r);
    const held = fileBytes(dbPath);
    console.log(`${ROUNDS} rounds, transaction open   file=${mb(held)} MB   (+${mb(held - base)} MB)`);

    // -- the same churn with nothing open --------------------------------------
    await session.abortTransaction();
    await session.endSession();
    for (let r = ROUNDS + 1; r <= ROUNDS * 2; r++) await round(r);
    const freed = fileBytes(dbPath);
    console.log(`${ROUNDS} more, nothing open        file=${mb(freed)} MB   (+${mb(freed - held)} MB)`);

    const stats = await db.command({ collStats: 'c' });
    console.log(`collStats: count=${stats.count} size=${mb(stats.size)} MB storage=${mb(stats.storageSize)} MB free=${mb(stats.freeStorageSize)} MB`);

    // The claim: churn with a snapshot open costs more file than the same churn
    // without one, and the second half does not keep growing at the first
    // half's rate. Reported rather than asserted -- what "acceptable" is here is
    // a judgement, and this prints the numbers it would be made from.
    const heldGrowth = held - base;
    const freeGrowth = freed - held;
    console.log(`growth with snapshot held: ${mb(heldGrowth)} MB; without: ${mb(freeGrowth)} MB`);
    // **Inconclusive is a real outcome here**, and saying so beats a verdict.
    // Reclamation gives back whole slab windows, so a run too small to fill one
    // frees nothing in *either* half and the two halves come out equal -- which
    // is not evidence that the horizon works and not evidence that it does not.
    // The first version of this called that SUSPECT and cried at 500 documents.
    const same = Math.abs(freeGrowth - heldGrowth) <= heldGrowth * 0.1;
    if (same) {
        console.log('HORIZON_INCONCLUSIVE (too little churn for a window to fill; try more --rounds or --docs)');
    } else {
        console.log(freeGrowth < heldGrowth ? 'HORIZON_OK' : 'HORIZON_SUSPECT');
    }

    await client.close();
    server.kill('SIGKILL');
    fs.rmSync(dir, { recursive: true, force: true });
})().catch(async (e) => { console.error('ERR', e.message); process.exit(1); });
