// Retention of changed grants across checkpoint/WAL and real clean/crash restarts.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const { MongoClient } = require('../../e2e/node_modules/mongodb');
const bin = process.env.AUTHZ_BIN || path.resolve(__dirname, '../../../zig-out/bin/multiforadb');
const port = Number(process.env.AUTHZ_PERSISTENCE_PORT || 27067);
const options = { serverSelectionTimeoutMS: 300, timeoutMS: 5000 };
const url = (user = '') => `mongodb://${user ? `${user}:local_roles_test@` : ''}127.0.0.1:${port}/?authSource=admin&directConnection=true`;

async function main() {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'multiforadb-roles-'));
    let server;
    let exited;
    let checks = 0;
    const clients = [];
    async function start() {
        let log = '';
        server = spawn(bin, ['--db', path.join(directory, 'data.log'), '--port', String(port), '--auth',
            '--bootstrap-user', 'roles_root'], {
            env: { ...process.env, MULTIFORADB_BOOTSTRAP_PASSWORD: 'local_roles_test' },
        });
        exited = once(server, 'exit');
        server.stderr.on('data', (chunk) => { log += chunk; });
        server.stdout.on('data', (chunk) => { log += chunk; });
        for (let attempt = 0; attempt < 30; attempt += 1) {
            assert.equal(server.exitCode, null, log);
            const client = new MongoClient(url(), options);
            try { await client.connect(); await client.db('admin').command({ ping: 1 }); return; }
            catch { /* The child is still opening its file. */ }
            finally { await client.close(); }
        }
        throw new Error(`server did not become ready: ${log}`);
    }
    async function connect(user) {
        const client = await new MongoClient(url(user), options).connect();
        clients.push(client);
        return client;
    }
    async function stop(signal) {
        for (const client of clients.splice(0)) await client.close();
        server.kill(signal);
        const [code, killed] = await exited;
        if (signal === 'SIGTERM') assert.equal(code, 0);
        else assert.equal(killed, 'SIGKILL');
        checks += 1;
    }
    try {
        await start();
        // roles_root is the --bootstrap-user.
        let root = await connect('roles_root');
        await root.db('admin').command({
            createUser: 'roles_reader', pwd: 'local_roles_test', roles: [{ role: 'read', db: 'roles_gate' }],
        });
        await root.db('roles_gate').collection('c').insertOne({ _id: 1 });
        await root.db('admin').command({ updateUser: 'roles_reader', roles: [{ role: 'readWrite', db: 'roles_gate' }] });
        await stop('SIGTERM');
        assert.equal(fs.statSync(path.join(directory, 'data.log')).size, 16);
        checks += 1;
        await start();
        root = await connect('roles_root');
        const reader = await connect('roles_reader');
        await reader.db('roles_gate').collection('c').insertOne({ _id: 2 });
        checks += 1;
        const users = await root.db('admin').command({ usersInfo: 1 });
        assert.deepEqual(users.users.find((user) => user.user === 'roles_reader').roles,
            [{ role: 'readWrite', db: 'roles_gate' }]);
        checks += 1;
        await root.db('admin').command({ updateUser: 'roles_reader', roles: [] });
        await stop('SIGKILL');
        await start();
        root = await connect('roles_root');
        const empty = await connect('roles_reader');
        await assert.rejects(empty.db('roles_gate').collection('c').insertOne({ _id: 3 }),
            (error) => error.code === 13);
        checks += 1;
        assert.equal(await root.db('roles_gate').collection('c').countDocuments({ _id: 3 }), 0);
        checks += 1;
        await stop('SIGTERM');
        await start();
        const afterCheckpoint = await connect('roles_reader');
        await assert.rejects(afterCheckpoint.db('roles_gate').collection('c').findOne({}),
            (error) => error.code === 13);
        checks += 1;
        await stop('SIGTERM');
        console.log(`${checks} persistence checks passed\nAUTHORIZATION_PERSISTENCE_OK`);
    } finally {
        for (const client of clients) await client.close();
        if (server?.exitCode === null && server.signalCode === null) { server.kill('SIGTERM'); await exited; }
        fs.rmSync(directory, { recursive: true, force: true });
    }
}

main().catch((error) => { console.error(error.stack); process.exitCode = 1; });
