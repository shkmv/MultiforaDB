// The connection ceiling, and the live connection gauge beside it.
//
// Both live in the accept loop and in `serverStatus`, which no unit test
// reaches: `src/server.zig`'s loop needs a real listener and real sockets, and
// the gauge only means anything once a connection has actually closed. So this
// is a gate, it drives raw sockets rather than the driver, and it asserts.
//
//   node tests/e2e/limits.js
//
// It spawns its own server on a fresh database with a deliberately tiny
// `--max-connections`, so it needs nothing running.
//
// Raw sockets rather than the official driver, on purpose: a driver owns a
// connection *pool* and reconnects on its own, so "the 5th connection is
// refused" is not a thing it can be asked. A socket either stays open or it
// does not.
const path = require('path');
const fs = require('fs');
const os = require('os');
const net = require('net');
const { spawn } = require('child_process');
const { MongoClient } = require(path.join(__dirname, 'node_modules', 'mongodb'));

const PORT = parseInt(process.env.LIMITS_PORT || '27042', 10);
const BIN = path.join(__dirname, '..', '..', 'zig-out', 'bin', 'multiforadb');
const CAP = 4;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

let pass = 0;
const failures = [];
function ok(label, cond, detail) {
    if (cond) pass += 1;
    else failures.push(`${label}${detail ? ': ' + detail : ''}`);
}

// Opens a TCP connection and reports whether the server kept it. A refused
// connection is accepted at the TCP layer and then closed with no reply, which
// is what mongod does at maxIncomingConnections -- so "refused" here means the
// socket died shortly after connecting, not that connect() failed.
function open(port) {
    return new Promise((resolve) => {
        const s = net.connect(port, '127.0.0.1');
        let settled = false;
        const done = (kept) => { if (!settled) { settled = true; resolve({ kept, sock: s }); } };
        s.on('connect', () => setTimeout(() => done(!s.destroyed), 300));
        s.on('error', () => done(false));
        s.on('close', () => done(false));
    });
}

(async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'limits-gate-'));
    const server = spawn(BIN, [
        '--port', String(PORT),
        '--db', path.join(dir, 'l.log'),
        '--max-connections', String(CAP),
    ], { stdio: ['ignore', 'pipe', 'pipe'] });
    let dead = null;
    server.on('exit', (c) => { dead = c; });

    const url = `mongodb://127.0.0.1:${PORT}/?directConnection=true`;
    let probe;
    for (let i = 0; i < 60; i++) {
        try { probe = await new MongoClient(url, { serverSelectionTimeoutMS: 500, maxPoolSize: 1 }).connect(); break; }
        catch (e) { if (dead !== null) { console.log('server died on startup'); process.exit(1); } await sleep(250); }
    }
    if (!probe) { console.log('server never came up'); process.exit(1); }

    // ---- the gauge -------------------------------------------------------
    // Measured through the driver, which is holding exactly one pooled socket.
    const before = (await probe.db('admin').command({ serverStatus: 1 })).connections;
    ok('connections.current is a small live number', before.current > 0 && before.current <= CAP,
        JSON.stringify(before));
    ok('connections.available is the rest of the ceiling',
        before.available === CAP - before.current, JSON.stringify(before));
    ok('connections.totalCreated is reported', typeof before.totalCreated === 'number');

    // ---- the ceiling -----------------------------------------------------
    // Fill it with raw sockets. One slot is already held by `probe`.
    const held = [];
    for (let i = 0; i < CAP - before.current; i++) {
        const r = await open(PORT);
        ok(`connection ${i + 1} under the ceiling is kept`, r.kept);
        held.push(r.sock);
    }

    // The next one is over it.
    const over = await open(PORT);
    ok('the connection past the ceiling is refused', !over.kept);

    // ---- and the gauge comes back down -----------------------------------
    // This is the half that only ever rising would hide.
    const atCap = (await probe.db('admin').command({ serverStatus: 1 })).connections;
    ok('current rose to the ceiling', atCap.current === CAP, JSON.stringify(atCap));
    ok('available fell to zero', atCap.available === 0, JSON.stringify(atCap));

    for (const s of held) s.destroy();
    await sleep(600);

    const after = (await probe.db('admin').command({ serverStatus: 1 })).connections;
    ok('current falls back after the sockets close', after.current === before.current,
        `${JSON.stringify(before)} -> ${JSON.stringify(after)}`);
    ok('totalCreated did not fall', after.totalCreated >= atCap.totalCreated);

    // And the server serves again once there is room, which proves the refusal
    // released its slot rather than leaking one.
    const again = await open(PORT);
    ok('a connection is served again once there is room', again.kept);
    again.sock.destroy();

    await probe.close();
    server.kill('SIGKILL');
    await sleep(200);

    // ---- the handshake reaper -------------------------------------------
    // Its own server, with a budget short enough to test against.
    const dir2 = fs.mkdtempSync(path.join(os.tmpdir(), 'limits-hs-'));
    const PORT2 = PORT + 100;
    const srv2 = spawn(BIN, [
        '--port', String(PORT2),
        '--db', path.join(dir2, 'h.log'),
        '--handshake-timeout-ms', '1000',
    ], { stdio: ['ignore', 'pipe', 'pipe'] });
    let dead2 = null;
    srv2.on('exit', (c) => { dead2 = c; });

    const url2 = `mongodb://127.0.0.1:${PORT2}/?directConnection=true`;
    let probe2;
    for (let i = 0; i < 60; i++) {
        try { probe2 = await new MongoClient(url2, { serverSelectionTimeoutMS: 500, maxPoolSize: 1 }).connect(); break; }
        catch (e) { if (dead2 !== null) { console.log('server 2 died'); process.exit(1); } await sleep(250); }
    }
    if (!probe2) { console.log('server 2 never came up'); process.exit(1); }

    // A peer that connects and says nothing.
    const silent = net.connect(PORT2, '127.0.0.1');
    await new Promise((r) => silent.on('connect', r));
    // Half the budget: still alive.
    await sleep(500);
    ok('a silent connection survives inside its budget', !silent.destroyed);
    // Well past it, plus a sweep tick.
    await sleep(2500);
    ok('a silent connection is closed past its budget', silent.destroyed);

    // And the driver's pooled connection, which has spoken and is now idle for
    // longer than the budget, is left alone. This is the half that would break
    // every real client if the reaper timed idleness instead of the handshake.
    ok('an idle connection that has spoken survives',
        (await probe2.db('admin').command({ ping: 1 })).ok === 1);

    await probe2.close();
    srv2.kill('SIGKILL');
    fs.rmSync(dir2, { recursive: true, force: true });
    fs.rmSync(dir, { recursive: true, force: true });

    // ---- maxTimeMS --------------------------------------------------------
    // Needs a collection big enough that a scan can be made to overrun a 1 ms
    // budget, so it runs on its own server rather than the ceiling-limited one.
    const dir3 = fs.mkdtempSync(path.join(os.tmpdir(), 'limits-mt-'));
    const PORT3 = PORT + 300;
    const srv3 = spawn(BIN, ['--port', String(PORT3), '--db', path.join(dir3, 'm.log')],
        { stdio: ['ignore', 'pipe', 'pipe'] });
    let dead3 = null;
    srv3.on('exit', (c) => { dead3 = c; });
    let mc;
    for (let i = 0; i < 60; i++) {
        try { mc = await new MongoClient(`mongodb://127.0.0.1:${PORT3}/?directConnection=true`,
            { serverSelectionTimeoutMS: 500 }).connect(); break; }
        catch (e) { if (dead3 !== null) { console.log('server 3 died'); process.exit(1); } await sleep(250); }
    }
    if (!mc) { console.log('server 3 never came up'); process.exit(1); }
    const mdb = mc.db('t');

    const rows = [];
    for (let i = 0; i < 120000; i++) rows.push({ _id: i, v: i % 997, s: 'x'.repeat(60) });
    for (let i = 0; i < rows.length; i += 20000) {
        await mdb.collection('big').insertMany(rows.slice(i, i + 20000), { ordered: false });
    }

    async function codeOf(cmd) {
        try { await mdb.command(cmd); return null; } catch (e) { return e.code; }
    }
    async function codeOf2(client, dbName, cmd) {
        try { await client.db(dbName).command(cmd); return null; } catch (e) { return e.code; }
    }

    // Validation. Every expectation recorded from mongod 8.3.7 -- three
    // different codes, which is why a single "invalid argument" would be wrong.
    ok('maxTimeMS -1 is BadValue',        (await codeOf({ find: 'big', filter: {}, limit: 1, maxTimeMS: -1 })) === 2);
    ok('maxTimeMS "abc" is TypeMismatch', (await codeOf({ find: 'big', filter: {}, limit: 1, maxTimeMS: 'abc' })) === 14);
    ok('maxTimeMS 5.5 is FailedToParse',  (await codeOf({ find: 'big', filter: {}, limit: 1, maxTimeMS: 5.5 })) === 9);
    ok('maxTimeMS over int32 is BadValue',(await codeOf({ find: 'big', filter: {}, limit: 1, maxTimeMS: 2147483648 })) === 2);
    ok('maxTimeMS 0 means no limit',      (await codeOf({ find: 'big', filter: {}, limit: 1, maxTimeMS: 0 })) === null);
    ok('maxTimeMS null means no limit',   (await codeOf({ find: 'big', filter: {}, limit: 1, maxTimeMS: null })) === null);

    // And it fires. A filter matching nothing forces a full scan before the
    // first batch can be produced, which is the shape that slipped past an
    // earlier version of this check.
    const none = { $expr: { $lt: [{ $add: ['$v', 0] }, -1] } };
    const all = { $expr: { $gt: [{ $add: ['$v', 0] }, -1] } };
    ok('find overruns its budget',      (await codeOf({ find: 'big', filter: none, maxTimeMS: 1 })) === 50);
    ok('count overruns its budget',     (await codeOf({ count: 'big', query: all, maxTimeMS: 1 })) === 50);
    ok('distinct overruns its budget',  (await codeOf({ distinct: 'big', key: 'v', query: all, maxTimeMS: 1 })) === 50);
    ok('update overruns its budget',
        (await codeOf({ update: 'big', updates: [{ q: all, u: { $set: { t: 1 } }, multi: true }], maxTimeMS: 1 })) === 50);
    ok('$group overruns its budget',
        (await codeOf({ aggregate: 'big', pipeline: [{ $group: { _id: '$v', n: { $sum: 1 } } }], cursor: {}, maxTimeMS: 1 })) === 50);
    // The worst case in the pipeline: no index on the foreign side, so this is
    // every document against every document.
    ok('$lookup overruns its budget',
        (await codeOf({ aggregate: 'big', pipeline: [{ $lookup: { from: 'big', localField: 'v', foreignField: 'v', as: 'j' } }], cursor: {}, maxTimeMS: 1 })) === 50);

    // The other direction, which is the half that would pass against a server
    // that simply refused everything.
    ok('a generous budget does not fire',
        (await codeOf({ aggregate: 'big', pipeline: [{ $group: { _id: '$v', n: { $sum: 1 } } }], cursor: {}, maxTimeMS: 60000 })) === null);
    ok('a cheap query under a tiny budget does not fire',
        (await codeOf({ find: 'big', filter: { _id: 5 }, maxTimeMS: 1 })) === null);

    await mc.close();

    // ---- currentOp and killOp ---------------------------------------------
    // Reuses the maxTimeMS server, which already has a collection big enough to
    // make an operation last long enough to be seen and killed.
    const adminC = new MongoClient(`mongodb://127.0.0.1:${PORT3}/?directConnection=true`,
        { serverSelectionTimeoutMS: 5000 });
    await adminC.connect();
    const adm = adminC.db('admin');

    // Shapes, all recorded from mongod 8.3.7.
    ok('currentOp answers inprog', Array.isArray((await adm.command({ currentOp: 1 })).inprog));
    ok('currentOp outside admin is Unauthorized',
        (await codeOf2(adminC, 't', { currentOp: 1 })) === 13);
    ok('killOp outside admin is Unauthorized',
        (await codeOf2(adminC, 't', { killOp: 1, op: 1 })) === 13);
    ok('killOp with no op is NoSuchKey',
        (await codeOf2(adminC, 'admin', { killOp: 1 })) === 4);
    ok('killOp with a string op is TypeMismatch',
        (await codeOf2(adminC, 'admin', { killOp: 1, op: 'abc' })) === 14);
    // An id matching nothing still answers ok -- "attempting" is the whole of
    // what a kill promises, and reporting not-found would invite a retry of
    // something that had already finished.
    const bogus = await adm.command({ killOp: 1, op: 999999999 });
    ok('killOp with an unknown op is ok', bogus.ok === 1 && bogus.info === 'attempting to kill op');

    // The real thing: start something slow, see it, kill it, watch it die.
    const victimC = new MongoClient(`mongodb://127.0.0.1:${PORT3}/?directConnection=true`,
        { serverSelectionTimeoutMS: 5000, maxPoolSize: 1 });
    await victimC.connect();
    let victimCode = 'still running';
    const victim = victimC.db('t').command({
        aggregate: 'big',
        pipeline: [{ $lookup: { from: 'big', localField: 'v', foreignField: 'v', as: 'j' } }, { $count: 'n' }],
        cursor: {},
    }).then(() => { victimCode = 'finished'; }).catch((e) => { victimCode = e.code; });

    await sleep(1200);
    const inprog = (await adm.command({ currentOp: 1 })).inprog.filter((o) => o.ns && o.ns.startsWith('t.'));
    ok('currentOp shows the running operation', inprog.length === 1,
        JSON.stringify(inprog.map((o) => o.ns)));
    if (inprog.length === 1) {
        const o = inprog[0];
        ok('the row names the command', o.command && Object.keys(o.command)[0] === 'aggregate');
        ok('the row names the namespace', o.ns === 't.big', o.ns);
        ok('the row carries a client address', typeof o.client === 'string' && o.client.length > 0);
        // int32 like mongod's, which is what keeps it representable in every
        // tool that reads it as a JSON number.
        ok('opid is an int32', Number.isSafeInteger(o.opid) && Math.abs(o.opid) <= 2147483647, String(o.opid));
        ok('the row has a running time', typeof o.secs_running === 'number');

        const k = await adm.command({ killOp: 1, op: o.opid });
        ok('killOp accepts the opid', k.ok === 1);
        // Bounded, because the failure being guarded against is precisely an
        // operation that does *not* stop: without this, a regression here hangs
        // the gate instead of failing it, and a hang reads as infrastructure
        // trouble rather than as the bug it is.
        await Promise.race([victim, sleep(20000)]);
        // 11601/Interrupted, measured from mongod against the same shape.
        ok('the killed operation answers Interrupted', victimCode === 11601, String(victimCode));
    } else {
        await Promise.race([victim, sleep(20000)]);
    }

    await sleep(400);
    const idle = (await adm.command({ currentOp: 1 })).inprog.filter((o) => o.ns && o.ns.startsWith('t.'));
    ok('the registry empties when nothing is running', idle.length === 0, String(idle.length));

    await victimC.close().catch(() => {});
    await adminC.close().catch(() => {});

    srv3.kill('SIGKILL');
    fs.rmSync(dir3, { recursive: true, force: true });

    // ---- logging -----------------------------------------------------------
    // Every message used to be an unlevelled, untimestamped std.debug.print to
    // stderr: a routine startup note and a corruption warning looked the same
    // and neither could be correlated with anything.
    const logBase = PORT + 400;
    const dflt = await startExits(['--port', String(logBase)]);
    ok('a log line carries a timestamp', /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z /m.test(dflt.out),
        dflt.out.slice(0, 80));
    ok('a log line carries a level', /INFO /.test(dflt.out), dflt.out.slice(0, 80));

    const quiet = await startExits(['--port', String(logBase + 1), '--log-level', 'warn']);
    ok('--log-level suppresses lower levels', !/INFO /.test(quiet.out), quiet.out.slice(0, 120));

    ok('an unknown log level is refused',
        (await startExits(['--port', String(logBase + 2), '--log-level', 'shout'])).code === 1);

    // --log-file, and that a second run appends rather than truncating: a log
    // that loses yesterday on restart is not a log.
    const logDir = fs.mkdtempSync(path.join(os.tmpdir(), 'limits-log-'));
    const logPath = path.join(logDir, 'server.log');
    const toFile = await startExits(['--port', String(logBase + 3), '--log-file', logPath]);
    ok('--log-file keeps stderr clean', toFile.out.trim() === '', toFile.out.slice(0, 120));
    const firstRun = fs.readFileSync(logPath, 'utf8').split('\n').filter(Boolean).length;
    ok('--log-file receives the lines', firstRun > 0, String(firstRun));
    await startExits(['--port', String(logBase + 4), '--log-file', logPath]);
    const secondRun = fs.readFileSync(logPath, 'utf8').split('\n').filter(Boolean).length;
    ok('--log-file appends across restarts', secondRun > firstRun, `${firstRun} -> ${secondRun}`);
    fs.rmSync(logDir, { recursive: true, force: true });

    // ---- config file -------------------------------------------------------
    // Its lines are the flags exactly as typed, parsed by the same parser, so
    // what this pins is the *ordering*: the file first, the command line over
    // the top.
    const cfgDir = fs.mkdtempSync(path.join(os.tmpdir(), 'limits-cfg-'));
    const cfgPort = PORT + 500;
    const cfgPath = path.join(cfgDir, 'multifora.conf');
    fs.writeFileSync(cfgPath, [
        '# a comment',
        `--port ${cfgPort}`,
        `--db ${path.join(cfgDir, 'c.log')}`,
        '--max-connections 64   # an inline comment',
        '',
    ].join('\n'));

    const fromCfg = await startExits(['--config', cfgPath]);
    ok('a config file starts the server', fromCfg.code === 'running', fromCfg.out.slice(0, 160));

    // The override. Same config, a different port on the command line: if the
    // file won, nothing would be listening where this looks.
    const overridden = await startExits(['--config', cfgPath, '--port', String(cfgPort + 1)]);
    ok('the command line overrides the config file', overridden.code === 'running',
        overridden.out.slice(0, 160));
    ok('the override is visible in the log', new RegExp(`:${cfgPort + 1}`).test(overridden.out),
        overridden.out.slice(0, 200));

    // A config that is not there is a typo in a service unit, not a request to
    // run with defaults.
    ok('a missing config file is refused',
        (await startExits(['--config', path.join(cfgDir, 'absent.conf')])).code === 1);
    fs.rmSync(cfgDir, { recursive: true, force: true });

    // ---- clean shutdown ----------------------------------------------------
    // The server had no signal handler at all: `systemctl stop` was an abrupt
    // stop that recovery survived and that cost a full replay every restart.
    const sdDir = fs.mkdtempSync(path.join(os.tmpdir(), 'limits-sd-'));
    const sdPort = PORT + 600;
    const sdDb = path.join(sdDir, 's.log');
    const sd = spawn(BIN, ['--port', String(sdPort), '--db', sdDb, '--drain-ms', '2000'],
        { stdio: ['ignore', 'pipe', 'pipe'] });
    let sdOut = '';
    sd.stdout.on('data', (b) => { sdOut += b; });
    sd.stderr.on('data', (b) => { sdOut += b; });
    let sdExit = null;
    sd.on('exit', (c) => { sdExit = c; });

    let sdc;
    for (let i = 0; i < 60; i++) {
        try { sdc = await new MongoClient(`mongodb://127.0.0.1:${sdPort}/?directConnection=true`,
            { serverSelectionTimeoutMS: 500 }).connect(); break; }
        catch (e) { if (sdExit !== null) break; await sleep(250); }
    }
    if (sdc) {
        const rows = [];
        for (let i = 0; i < 20000; i++) rows.push({ _id: i, v: i % 97, s: 'q'.repeat(120) });
        for (let i = 0; i < rows.length; i += 10000) {
            await sdc.db('t').collection('c').insertMany(rows.slice(i, i + 10000), { ordered: false });
        }
        const logBefore = fs.statSync(sdDb).size;
        await sdc.close();

        // **An idle pooled connection must not hold the drain.** Every driver
        // keeps authenticated sockets open and idle, so a drain that waits for
        // connections waits out its whole deadline on a healthy server. This
        // holds one open across the SIGTERM and requires the stop to be quick
        // anyway -- e2e6 found this the hard way, its own five-second patience
        // being shorter than a ten-second drain.
        const idle = await new MongoClient(`mongodb://127.0.0.1:${sdPort}/?directConnection=true`,
            { serverSelectionTimeoutMS: 4000, maxPoolSize: 1 }).connect();
        await idle.db('t').command({ ping: 1 });

        const stopStarted = Date.now();
        sd.kill('SIGTERM');
        for (let i = 0; i < 100 && sdExit === null; i++) await sleep(100);
        const stopTook = Date.now() - stopStarted;
        ok('SIGTERM stops the server', sdExit !== null, String(sdExit));
        ok('an idle connection does not hold the drain', stopTook < 2000, `${stopTook}ms`);
        await idle.close().catch(() => {});
        ok('shutdown is announced', /shutdown complete/.test(sdOut), sdOut.slice(-160));

        // The whole point: a checkpoint ran, so the next start replays nothing
        // instead of replaying everything since the last armed checkpoint.
        const logAfter = fs.statSync(sdDb).size;
        ok('the shutdown checkpointed and truncated the log', logAfter < logBefore / 10,
            `${logBefore} -> ${logAfter}`);

        // And it is a *clean* shutdown, not a fast one: the data is all there.
        const again = spawn(BIN, ['--port', String(sdPort), '--db', sdDb], { stdio: 'ignore' });
        await sleep(1500);
        try {
            const c2 = await new MongoClient(`mongodb://127.0.0.1:${sdPort}/?directConnection=true`,
                { serverSelectionTimeoutMS: 4000 }).connect();
            const n = await c2.db('t').collection('c').countDocuments({});
            ok('every document survives a clean shutdown', n === 20000, String(n));
            await c2.close();
        } catch (e) {
            ok('every document survives a clean shutdown', false, e.message);
        }
        again.kill('SIGKILL');
    } else {
        ok('SIGTERM stops the server', false, 'shutdown server never came up');
    }
    fs.rmSync(sdDir, { recursive: true, force: true });

    // ---- the startup gate ------------------------------------------------
    // `--auth` with no users yet lets the first client create the first account
    // without credentials. That is meant to be a localhost-only concession, and
    // it stops being one the moment a proxy fronts the server, so the dangerous
    // combination is refused at startup instead. All four cases, because only
    // testing the refusal would pass against a server that refuses to start at
    // all.
    function startExits(args) {
        return new Promise((resolve) => {
            const d = fs.mkdtempSync(path.join(os.tmpdir(), 'limits-start-'));
            const p = spawn(BIN, ['--db', path.join(d, 's.log'), ...args], { stdio: ['ignore', 'pipe', 'pipe'] });
            let out = '';
            p.stdout.on('data', (b) => { out += b; });
            p.stderr.on('data', (b) => { out += b; });
            let done = false;
            const finish = (code) => {
                if (done) return;
                done = true;
                try { p.kill('SIGKILL'); } catch (_) {}
                fs.rmSync(d, { recursive: true, force: true });
                resolve({ code, out });
            };
            p.on('exit', (c) => finish(c));
            // Still alive after a moment means it started.
            setTimeout(() => finish('running'), 1500);
        });
    }

    const base = PORT + 200;
    const refused = await startExits(['--port', String(base), '--bind', '0.0.0.0', '--auth']);
    ok('--auth with no users refuses a network bind', refused.code === 1);
    ok('the refusal names the remedy', /127\.0\.0\.1/.test(refused.out), refused.out.slice(0, 120));

    ok('--auth with no users starts on loopback',
        (await startExits(['--port', String(base + 1), '--bind', '127.0.0.1', '--auth'])).code === 'running');

    // A network bind is the *recommended* shape behind a gateway, so it starts
    // -- but it has to say what crosses in clear, because a supported
    // configuration is only supported if the operator knows they are in it.
    const netBind = await startExits(['--port', String(base + 2), '--bind', '0.0.0.0']);
    ok('a network bind without --auth starts', netBind.code === 'running');
    ok('a network bind warns about cleartext', /no TLS/.test(netBind.out), netBind.out.slice(0, 160));

    const loopBind = await startExits(['--port', String(base + 3), '--bind', '127.0.0.1']);
    ok('a loopback bind does not warn', !/no TLS/.test(loopBind.out), loopBind.out.slice(0, 160));

    if (failures.length) {
        console.log(`\n${pass} passed, ${failures.length} FAILED`);
        for (const f of failures) console.log('  FAIL ' + f);
        process.exit(1);
    }
    console.log(`\n${pass}/${pass} checks passed`);
    console.log('LIMITS_OK');
})();
