// A retryable write survives the server dying under it.
//
//   node tests/spec/retryable/crash.js [--port 27021] [--keep]
//
// Prints CRASH_RETRY_OK / CRASH_RETRY_FAIL, the same contract `run.js` uses.
//
// `run.js` next door cannot see this. It sends the same key twice to a server
// that stayed up, which is the whole wire-level fact and none of the durability
// one: whether the record reached disk with the write it describes. That is
// what this asserts, and it asserts it the way `tests/fuzz/crash-fuzz.js`
// asserts durability -- SIGKILL, not a clean shutdown, because a clean shutdown
// is the case that cannot fail.
//
// Two rounds, because there are two places the record can live and only one of
// them is exercised by a short test:
//
//   log      write, kill, reopen. The record is replayed out of the log.
//   catalog  write, force a checkpoint, kill, reopen. The log has been
//            truncated past the record and the catalog section is the only
//            thing that still knows.
//
// The second is the one the design review was actually about: a table living
// only in the log would forget a session at a checkpoint boundary rather than
// at thirty minutes.
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { Raw, lsid, strip, normalize, Long } = require('./raw');

const argv = process.argv.slice(2);
function opt(name, dflt) {
    const i = argv.indexOf('--' + name);
    if (i < 0) return dflt;
    const v = argv[i + 1];
    return v === undefined || v.startsWith('--') ? true : v;
}

const PORT = parseInt(opt('port', '27021'), 10);
const KEEP = opt('keep', false) !== false;
const BIN = path.join(__dirname, '..', '..', '..', 'zig-out', 'bin', 'multiforadb');
const DB = 'retrycrash';
const COLL = 'c';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let server = null;
let expectingDeath = false;

function start(dbfile) {
    server = spawn(BIN, ['--port', String(PORT), '--db', dbfile], { stdio: ['ignore', 'ignore', 'inherit'] });
    server.on('exit', (code, sig) => {
        if (!expectingDeath) {
            console.error(`server died unexpectedly: code=${code} sig=${sig}`);
            process.exit(1);
        }
    });
}

async function connect() {
    for (let i = 0; i < 100; i++) {
        try {
            return await new Raw(PORT).connect();
        } catch {
            await sleep(50);
        }
    }
    throw new Error(`no server on :${PORT}`);
}

async function kill() {
    expectingDeath = true;
    server.kill('SIGKILL');
    // Wait for the port to actually be free, or the next start races it.
    for (let i = 0; i < 200; i++) {
        if (server.exitCode !== null || server.signalCode !== null) break;
        await sleep(10);
    }
    await sleep(100);
    expectingDeath = false;
}

const failures = [];
function check(what, ok, detail) {
    if (ok) return;
    failures.push(`${what}: ${detail}`);
    console.log(`    FAIL  ${what} -- ${detail}`);
}

/// `checkpoint` decides whether the record has to survive the log being
/// truncated, which is the case the catalog section exists for.
async function round(name, dbfile, checkpoint) {
    start(dbfile);
    let raw = await connect();
    await raw.cmd({ drop: COLL, $db: DB });

    const session = name === 'log' ? 1 : 2;
    const cmd = {
        insert: COLL,
        documents: [{ tag: name }],
        lsid: lsid(session),
        txnNumber: Long.fromNumber(1),
        $db: DB,
    };
    const first = normalize(strip(await raw.cmd(cmd)));
    check(`${name}: the first write`, first.ok === 1 && first.n === 1, JSON.stringify(first));
    // No `_id` in the document on purpose: the server minted one, and a retry
    // that re-executes mints a second. With an explicit `_id` a double-apply
    // would surface as a duplicate-key error, which is a *visible* failure --
    // this way it surfaces as two documents, which is the silent one.
    check(`${name}: the write landed`, (await count(raw)) === 1, 'expected one document');

    if (checkpoint) {
        // Write until the log is *observed* to have been truncated, rather than
        // guessing at a byte count. Guessing is how this round came to pass
        // vacuously the first time it was written: eight rounds of filler left
        // the log un-truncated, the record was still in it, and disabling the
        // catalog section entirely did not turn the test red.
        const before = fs.statSync(dbfile).size;
        // Incompressible: the log is LZ4 blocks, and a run of one byte
        // compresses to almost nothing, so it never reached a checkpoint.
        const filler = () => require('crypto').randomBytes(48 * 1024).toString('base64');
        let truncated = false;
        for (let i = 0; i < 40 && !truncated; i++) {
            const docs = [];
            for (let j = 0; j < 64; j++) docs.push({ pad: filler() });
            await raw.cmd({ insert: 'filler', documents: docs, $db: DB });
            truncated = fs.statSync(dbfile).size < before;
        }
        check(`${name}: a checkpoint truncated the log`, truncated, 'the log never shrank');
        if (!truncated) return;
    }

    await kill();
    start(dbfile);
    raw = await connect();

    const retry = normalize(strip(await raw.cmd(cmd)));
    check(
        `${name}: the retry replays`,
        retry.ok === 1 && retry.n === 1 && JSON.stringify(retry.retriedStmtIds) === '[0]',
        JSON.stringify(retry),
    );
    // The assertion the whole file is for.
    const after = await count(raw);
    check(`${name}: the write is not applied twice`, after === 1, `${after} documents`);

    // And the transaction-number floor came back with it.
    const older = normalize(strip(await raw.cmd({
        insert: COLL,
        documents: [{ tag: 'older' }],
        lsid: lsid(session),
        txnNumber: Long.fromNumber(0),
        $db: DB,
    })));
    check(`${name}: an older number is still too old`, older.code === 225, JSON.stringify(older));

    raw.close();
    await kill();
}

async function count(raw) {
    const r = await raw.cmd({ find: COLL, filter: { tag: { $exists: true } }, $db: DB });
    return r.cursor ? r.cursor.firstBatch.filter((d) => d.tag !== 'older').length : -1;
}

async function main() {
    if (!fs.existsSync(BIN)) {
        console.error(`no server binary at ${BIN} -- run \`zig build\` first`);
        process.exit(1);
    }
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'retrycrash-'));
    try {
        await round('log', path.join(dir, 'log.db'), false);
        await round('catalog', path.join(dir, 'catalog.db'), true);
    } finally {
        if (server && server.exitCode === null) {
            expectingDeath = true;
            try { server.kill('SIGKILL'); } catch {}
        }
        if (!KEEP) fs.rmSync(dir, { recursive: true, force: true });
    }
    console.log(failures.length === 0 ? 'CRASH_RETRY_OK' : 'CRASH_RETRY_FAIL');
    process.exit(failures.length === 0 ? 0 : 1);
}

main().catch((e) => {
    console.error('CRASH_RETRY_ERROR', e);
    if (server) { expectingDeath = true; try { server.kill('SIGKILL'); } catch {} }
    process.exit(1);
});
