// The full-disk gate: a volume with no room left must refuse writes, not kill
// the server.
//
// The data file is mmap'd and grown with `ftruncate`, which leaves a hole. A hole
// is only filled when its page is first dirtied, and a fill that finds no space
// is SIGBUS in the middle of a memcpy -- no reply, no error, a dead process, and
// one that died again at the next open for as long as the disk stayed full.
// `Pager.grow_to` now claims the blocks with `fallocate` up front, where the
// failure is an error return that reaches the client as OutOfDiskSpace (14031).
//
//   node tests/e2e/diskfull.js
//
// Needs an ordinary file system with a hard limit, and gets one without root:
// `unshare -Urm` gives the process its own mount namespace, in which it may mount
// a size-limited tmpfs. Where unprivileged user namespaces are off, or on a
// platform with no `unshare`, it prints DISKFULL_SKIP and exits 0 rather than
// pretending to have run. Linux only, which is also the only place the fix is:
// macOS has no `fallocate` and its files stay sparse (see `Pager.back_with_blocks`).
//
// Re-executes itself inside the namespace (`--inner`), so the volume, the server
// and the driver all live in it. The port is on the host network and the driver
// connects over loopback.
//
// DISKFULL_VERBOSE=1 prints 80 lines of each server's log on a failure instead of 6.
//
// Mutation check: make `back_range` in src/pager.zig return immediately and this
// goes red -- the server dies of SIGBUS on the first write the volume cannot hold.
const path = require('path');
const fs = require('fs');
const os = require('os');
const crypto = require('crypto');
const { spawn, spawnSync, execFileSync } = require('child_process');

const PORT = parseInt(process.env.DISKFULL_PORT || '27250', 10);
const BIN = process.env.MFDB_BIN ||
  path.join(__dirname, '..', '..', 'zig-out', 'bin', 'multiforadb');
const VOLUME_MB = 200;
const FILLER_MB = 16;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

if (!process.argv.includes('--inner')) {
    const probe = spawnSync('unshare', ['-Urm', 'true'], { stdio: 'ignore' });
    if (probe.error || probe.status !== 0) {
        console.log('no unprivileged mount namespace here; the full-disk gate did not run');
        console.log('DISKFULL_SKIP');
        process.exit(0);
    }
    const run = spawnSync('unshare', ['-Urm', process.execPath, __filename, '--inner'],
        { stdio: 'inherit', env: process.env });
    process.exit(run.status === null ? 1 : run.status);
}

const { MongoClient } = require(path.join(__dirname, 'node_modules', 'mongodb'));

let pass = 0;
const failures = [];
function ok(label, cond, detail) {
    if (cond) pass += 1;
    else failures.push(`${label}${detail ? ': ' + detail : ''}`);
}

(async () => {
    const logs = fs.mkdtempSync(path.join(os.tmpdir(), 'diskfull-logs-'));
    const vol = fs.mkdtempSync(path.join(os.tmpdir(), 'diskfull-vol-'));
    execFileSync('mount', ['-t', 'tmpfs', '-o', `size=${VOLUME_MB}m`, 'tmpfs', vol]);
    const filler = path.join(vol, 'filler');
    fs.writeFileSync(filler, Buffer.alloc(FILLER_MB << 20));
    const dbPath = path.join(vol, 't.log');

    let server = null;
    let launches = 0;
    const alive = () => server !== null && server.exitCode === null && server.signalCode === null;
    const how = () => (server === null ? 'never started'
        : `exit=${server.exitCode} signal=${server.signalCode}`);

    async function start(db = dbPath) {
        launches += 1;
        const out = fs.openSync(path.join(logs, `server-${launches}.log`), 'w');
        server = spawn(BIN, ['--port', String(PORT), '--db', db], { stdio: ['ignore', out, out] });
        for (let i = 0; i < 80; i++) {
            if (!alive()) return null;
            try {
                const c = await new MongoClient(`mongodb://127.0.0.1:${PORT}`,
                    { serverSelectionTimeoutMS: 400 }).connect();
                await c.db('admin').command({ ping: 1 });
                return c;
            } catch { await sleep(250); }
        }
        return null;
    }
    async function crash() {
        if (!alive()) return;
        const gone = new Promise((resolve) => server.once('exit', resolve));
        server.kill('SIGKILL');
        await gone;
    }
    async function codeOf(f) {
        try { await f(); return null; } catch (e) { return e.code ?? e.name; }
    }

    const items = (c) => c.db('d').collection('items');
    const payload = () => crypto.randomBytes(12000).toString('base64'); // ~16 KB, incompressible

    try {
        let client = await start();
        ok('server starts on the empty volume', client !== null, how());
        if (client === null) throw new Error('no server');

        // 1. Fill until the volume refuses. Every batch the driver gets an
        //    acknowledgement for must survive; the batch that fails need not.
        let acked = 0;
        let refused = null;
        for (let i = 0; refused === null; i++) {
            const docs = Array.from({ length: 20 }, (_, j) => ({ _id: i * 20 + j, p: payload() }));
            try {
                await items(client).insertMany(docs, { ordered: true, writeConcern: { w: 1, j: true } });
                acked += 20;
            } catch (e) { refused = e; }
            if (i > 20000) throw new Error('the volume never filled');
        }
        ok('some writes were acknowledged before the volume filled', acked > 0, `acked ${acked}`);
        ok('a full volume is an error reply, not a dropped connection',
            refused.name !== 'MongoNetworkError' && refused.code !== undefined,
            `${refused.name}: ${refused.message}`);
        ok('the error is OutOfDiskSpace (14031)', refused.code === 14031, `code ${refused.code}`);
        await sleep(300);
        ok('the server is still running after the volume filled', alive(), how());

        // 2. Still full: more writes are refused the same way, reads keep working.
        ok('a second write is refused with the same code, no crash',
            (await codeOf(() => items(client).insertOne({ _id: 'again', p: payload() }))) === 14031);
        ok('the server survived the repeated refusal', alive(), how());
        const present = await items(client).countDocuments({ _id: { $lt: acked } });
        ok('reads still see every acknowledged document', present === acked, `${present} of ${acked}`);

        // 3. Die with the volume still full, and come back on it. This is the case
        //    that used to be SIGBUS at open.
        await client.close().catch(() => {});
        await crash();
        client = await start();
        ok('the database opens on a volume that is still full', client !== null, how());
        if (client === null) throw new Error('no server after the crash');
        const after = await items(client).countDocuments({ _id: { $lt: acked } });
        ok('every acknowledged document survives the crash', after === acked, `${after} of ${acked}`);
        ok('a write to the reopened full volume is refused, not fatal',
            (await codeOf(() => items(client).insertOne({ _id: 'still-full', p: payload() }))) === 14031);
        ok('the reopened server is still running', alive(), how());

        // 4. An operator frees space; writing resumes without a restart.
        fs.unlinkSync(filler);
        const resumed = await codeOf(() => items(client).insertOne({ _id: 'resumed', p: 'x' }, { writeConcern: { w: 1, j: true } }));
        ok('writes succeed again once space is freed', resumed === null, `code ${resumed}`);
        await client.close().catch(() => {});
        await crash();
        client = await start();
        ok('the database opens after the second crash', client !== null, how());
        if (client === null) throw new Error('no server after the second crash');
        const final = await items(client).countDocuments({ _id: { $lt: acked } });
        ok('acknowledged documents are still all there', final === acked, `${final} of ${acked}`);
        ok('the write made after space was freed is durable',
            (await items(client).countDocuments({ _id: 'resumed' })) === 1);

        // 5. Many writers at once, one document per command, until the *log's* volume
        //    is full. The log is written when a command commits, after its record was
        //    applied and shown to readers, so a volume that only announced itself
        //    there left every writer's last document visible though its insert had
        //    failed -- and the log unusable. Now the room is claimed before the record
        //    is appended: a refused insert is not applied, and the log is not left
        //    unusable, so freeing space is enough.
        //
        //    The log has to be what fills first, and on one volume it never is: the
        //    pager claims its space a megabyte ahead and the log writes what it has.
        //    So the log goes on a small volume of its own and the data file, which
        //    the server finds through a symlink, on a large one.
        await client.close().catch(() => {});
        await crash();
        const walvol = fs.mkdtempSync(path.join(os.tmpdir(), 'diskfull-wal-'));
        const datavol = fs.mkdtempSync(path.join(os.tmpdir(), 'diskfull-data-'));
        execFileSync('mount', ['-t', 'tmpfs', '-o', 'size=24m', 'tmpfs', walvol]);
        execFileSync('mount', ['-t', 'tmpfs', '-o', 'size=400m', 'tmpfs', datavol]);
        const dbPath2 = path.join(walvol, 'w.log');
        fs.symlinkSync(path.join(datavol, 'w.data'), dbPath2 + '.data');
        const filler2 = path.join(walvol, 'filler');
        fs.writeFileSync(filler2, Buffer.alloc(4 << 20));
        client = await start(dbPath2);
        ok('the server starts with the log and the data file on different volumes', client !== null, how());
        if (client === null) throw new Error('no server on the split volumes');

        const conc = (c) => c.db('d').collection('conc');
        const acked2 = new Set();
        const outcomes = [];
        await Promise.all(Array.from({ length: 16 }, async (_, w) => {
            for (let i = 0; i < 100000; i++) {
                const id = `c-${w}-${i}`;
                try {
                    await conc(client).insertOne({ _id: id, p: crypto.randomBytes(2000).toString('base64') },
                        { writeConcern: { w: 1, j: true } });
                    acked2.add(id);
                } catch (e) { outcomes.push(e); return; }
            }
        }));
        ok('every concurrent writer was eventually refused', outcomes.length === 16, `${outcomes.length} of 16`);
        ok('each was refused with OutOfDiskSpace, none lost its connection',
            outcomes.every((e) => e.code === 14031 && e.name !== 'MongoNetworkError'),
            outcomes.map((e) => `${e.name}/${e.code}`).slice(0, 3).join(' '));
        ok('some of their writes were acknowledged first', acked2.size > 0, `acked ${acked2.size}`);
        ok('the server is still running after the concurrent fill', alive(), how());
        const visible = await conc(client).countDocuments({});
        ok('nothing is visible that was not acknowledged',
            visible === acked2.size, `${visible} visible, ${acked2.size} acknowledged`);
        fs.unlinkSync(filler2);
        const again = await codeOf(() => conc(client).insertOne({ _id: 'c-resumed', p: 'x' },
            { writeConcern: { w: 1, j: true } }));
        ok('writes resume without a restart once space is freed', again === null, `code ${again}`);
        await client.close().catch(() => {});
        await crash();
        client = await start(dbPath2);
        ok('the database opens after the concurrent fill and a crash', client !== null, how());
        if (client === null) throw new Error('no server after the concurrent fill');
        const kept = await conc(client).countDocuments({ _id: { $in: [...acked2, 'c-resumed'] } });
        ok('every acknowledged concurrent write survived the crash',
            kept === acked2.size + 1, `${kept} of ${acked2.size + 1}`);
        ok('and nothing else did', (await conc(client).countDocuments({})) === acked2.size + 1);
        await client.close().catch(() => {});
    } catch (e) {
        failures.push(`aborted: ${e.message}`);
    } finally {
        await crash();
        if (failures.length > 0) {
            for (const f of fs.readdirSync(logs)) {
                const text = fs.readFileSync(path.join(logs, f), 'utf8').trim().split('\n').slice(process.env.DISKFULL_VERBOSE ? -80 : -6).join('\n');
                console.log(`--- ${f} (tail)\n${text}`);
            }
        }
        fs.rmSync(logs, { recursive: true, force: true });
    }

    console.log(`${pass}/${pass + failures.length} checks passed`);
    for (const f of failures) console.log('FAILED: ' + f);
    console.log(failures.length === 0 ? 'DISKFULL_OK' : 'DISKFULL_FAIL');
    process.exit(failures.length === 0 ? 0 : 1);
})().catch((e) => { console.error('ERR', e.message); process.exit(1); });
