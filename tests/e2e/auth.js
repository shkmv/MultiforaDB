// M7's gate, and it is local because the upstream one cannot grade a server.
//
// `source/auth/tests/` is two things: `mongodb-oidc-no-retry.json`, which needs
// an OIDC provider, and `connection-string.json`, which tests how a *driver*
// parses a URI. Neither says anything about whether this server authenticates
// anybody -- the same shape the retryable-writes row hit, where 31 of 35 upstream
// files needed a failpoint. So the gate is here, it drives the official driver,
// and it asserts rather than prints.
//
//   node tests/e2e/auth.js
//
// It spawns its own server with `--auth` on a fresh database, so it needs nothing
// running.
const path = require('path');
const fs = require('fs');
const os = require('os');
const { spawn } = require('child_process');
const { MongoClient } = require(path.join(__dirname, 'node_modules', 'mongodb'));

const PORT = parseInt(process.env.AUTH_PORT || '27041', 10);
const BIN = path.join(__dirname, '..', '..', 'zig-out', 'bin', 'multiforadb');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

let pass = 0;
const failures = [];
function ok(label, cond, detail) {
    if (cond) pass += 1;
    else failures.push(`${label}${detail ? ': ' + detail : ''}`);
}
async function codeOf(f) {
    try { await f(); return null; } catch (e) { return e.code ?? e.codeName ?? 'threw'; }
}

(async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'auth-gate-'));
    const server = spawn(BIN, ['--port', String(PORT), '--db', path.join(dir, 'auth.log'), '--auth'], { stdio: ['ignore', 'pipe', 'pipe'] });
    let dead = null;
    server.on('exit', (c) => { dead = c; });
    const url = (creds) => `mongodb://${creds ? creds + '@' : ''}127.0.0.1:${PORT}/?authSource=admin`;

    let anon;
    for (let i = 0; i < 60; i++) {
        try { anon = await new MongoClient(url(), { serverSelectionTimeoutMS: 500 }).connect(); break; }
        catch (e) { if (dead !== null) { console.log('server died on startup'); process.exit(1); } await sleep(250); }
    }

    // The three a driver must be able to send before it can authenticate.
    ok('ping needs no auth', (await codeOf(() => anon.db('admin').command({ ping: 1 }))) === null);
    ok('hello needs no auth', (await codeOf(() => anon.db('admin').command({ hello: 1 }))) === null);
    ok('isMaster needs no auth', (await codeOf(() => anon.db('admin').command({ isMaster: 1 }))) === null);

    // And the rest do, with mongod's code.
    for (const [name, cmd] of [
        ['find', { find: 'c', filter: {} }],
        ['insert', { insert: 'c', documents: [{}] }],
        ['buildInfo', { buildInfo: 1 }],
        ['listDatabases', { listDatabases: 1 }],
        ['dbStats', { dbStats: 1 }],
        ['aggregate', { aggregate: 'c', pipeline: [], cursor: {} }],
    ]) {
        const code = await codeOf(() => anon.db(name === 'listDatabases' ? 'admin' : 't').command(cmd));
        ok(`${name} requires auth`, code === 13, `got ${code}`);
    }

    // The first user may be created on an empty table -- otherwise there is no way
    // to create one and the server is a brick -- and only the first.
    ok('bootstrap refuses a user without admin privileges', (await codeOf(() =>
        anon.db('admin').command({ createUser: 'bad_role', pwd: 'secret', roles: [] }))) === 2);
    ok('unsupported password normalization does not consume bootstrap', (await codeOf(() =>
        anon.db('admin').command({ createUser: 'bad_password', pwd: '\uff11', roles: ['root'] }))) === 2);
    ok('first createUser allowed', (await codeOf(() =>
        anon.db('admin').command({ createUser: 'alice', pwd: 'secret', roles: ['root'] }))) === null);
    ok('second createUser refused', (await codeOf(() =>
        anon.db('admin').command({ createUser: 'carol', pwd: 'x', roles: [] }))) === 13);
    await anon.close();

    // SCRAM, through the official driver.
    const c = await new MongoClient(url('alice:secret'), { serverSelectionTimeoutMS: 3000 }).connect();
    ok('authenticated insert', (await codeOf(() => c.db('t').collection('c').insertOne({ _id: 1 }))) === null);
    const doc = await c.db('t').collection('c').findOne({ _id: 1 });
    ok('authenticated find', doc && doc._id === 1);
    const info = await c.db('admin').command({ usersInfo: 1 });
    ok('usersInfo lists the user', info.users.some((u) => u._id === 'admin.alice'));
    ok('usersInfo hides credentials', info.users.every((u) => u.credentials === undefined));

    // Unsupported built-ins remain a refusal, rather than an ignored grant.
    const roleCode = await codeOf(() => c.db('admin').command({ createUser: 'bob', pwd: 'x', roles: ['readAnyDatabase'] }));
    ok('unsupported roles refused', roleCode === 31, `got ${roleCode}`);

    // An explicit mechanism the server does not offer.
    const mechCode = await codeOf(() => c.db('admin').command({
        saslStart: 1, mechanism: 'SCRAM-SHA-1', payload: Buffer.from('n,,n=alice,r=abc'),
    }));
    ok('unoffered mechanism is 334', mechCode === 334, `got ${mechCode}`);

    // A continue with no conversation is a protocol error, not a failed proof.
    const contCode = await codeOf(() => c.db('admin').command({
        saslContinue: 1, conversationId: 7, payload: Buffer.from('c=biws,r=x,p=y'),
    }));
    ok('stray saslContinue is not AuthenticationFailed', contCode !== 18, `got ${contCode}`);

    // logout takes the connection back to unauthenticated.
    await c.db('admin').command({ logout: 1 });
    ok('logout de-authenticates', (await codeOf(() => c.db('t').command({ dbStats: 1 }))) === 13);
    await c.close();

    // **The two that must be indistinguishable.** A wrong password and a user that
    // does not exist may differ in nothing a client can see, or the error tells an
    // attacker which half of a guess to change.
    const wrong = await codeOf(async () => {
        const b = await new MongoClient(url('alice:wrong'), { serverSelectionTimeoutMS: 2000 }).connect();
        await b.db('t').collection('c').findOne({}); await b.close();
    });
    const missing = await codeOf(async () => {
        const b = await new MongoClient(url('nobody:secret'), { serverSelectionTimeoutMS: 2000 }).connect();
        await b.db('t').collection('c').findOne({}); await b.close();
    });
    ok('wrong password is 18', wrong === 18, `got ${wrong}`);
    ok('unknown user answers the same', missing === wrong, `${missing} vs ${wrong}`);

    // Credentials survive a restart, or `--auth` would lock everyone out of a
    // database they can no longer open.
    server.kill('SIGKILL');
    await sleep(300);
    const again = spawn(BIN, ['--port', String(PORT), '--db', path.join(dir, 'auth.log'), '--auth'], { stdio: ['ignore', 'pipe', 'pipe'] });
    let c2;
    for (let i = 0; i < 60; i++) {
        try { c2 = await new MongoClient(url('alice:secret'), { serverSelectionTimeoutMS: 500 }).connect(); break; }
        catch (e) { await sleep(250); }
    }
    ok('the user survived a restart', c2 !== undefined);
    if (c2) {
        ok('and can still read', (await c2.db('t').collection('c').findOne({ _id: 1 }))?._id === 1);
        await c2.close();
    }
    // A kill-only gate misses authentication state omitted from a checkpoint:
    // the WAL still exists after SIGKILL, but SIGTERM checkpoints and truncates
    // it. Wait for the process to exit and check the truncation really happened.
    const cleanExit = new Promise((resolve) => again.once('exit', resolve));
    again.kill('SIGTERM');
    const cleanTimer = setTimeout(() => again.kill('SIGKILL'), 20000);
    const exitCode = await cleanExit;
    clearTimeout(cleanTimer);
    ok('clean shutdown exits successfully', exitCode === 0, `got ${exitCode}`);
    const logSize = fs.statSync(path.join(dir, 'auth.log')).size;
    ok('clean shutdown truncated the user WAL', logSize === 16);
    const third = spawn(BIN,
        ['--port', String(PORT), '--db', path.join(dir, 'auth.log'), '--auth'],
        { stdio: ['ignore', 'pipe', 'pipe'] });
    try {
        let c3;
        for (let i = 0; i < 60; i++) {
            try {
                c3 = await new MongoClient(url('alice:secret'), {
                    serverSelectionTimeoutMS: 500,
                }).connect();
                break;
            }
            catch (e) { await sleep(250); }
        }
        ok('credentials survived the checkpoint', c3 !== undefined);
        if (c3) {
            const recovered = await c3.db('t').collection('c').findOne({ _id: 1 });
            ok('checkpoint preserved documents too', recovered?._id === 1);
            await c3.close();
        }
    } finally {
        if (third.exitCode === null && third.signalCode === null) {
            const stopped = new Promise((resolve) => third.once('exit', resolve));
            third.kill('SIGKILL');
            await stopped;
        }
    }

    fs.rmSync(dir, { recursive: true, force: true });
    console.log(`${pass}/${pass + failures.length} checks passed`);
    for (const f of failures) console.log('FAILED: ' + f);
    console.log(failures.length === 0 ? 'AUTH_OK' : 'AUTH_FAIL');
    process.exit(failures.length === 0 ? 0 : 1);
})().catch((e) => { console.error('ERR', e.message); process.exit(1); });
