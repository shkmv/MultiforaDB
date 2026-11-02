// Self-contained role matrix against a fresh --auth standalone.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const { MongoClient } = require('../../e2e/node_modules/mongodb');
const bin = process.env.AUTHZ_BIN || path.resolve(__dirname, '../../../zig-out/bin/multiforadb');
const port = Number(process.env.AUTHZ_PORT || 27064);
const options = { serverSelectionTimeoutMS: 500, timeoutMS: 10000 };

async function main() {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'multiforadb-authz-'));
    let log = '';
    const server = spawn(bin, [
        '--db', path.join(directory, 'data.log'), '--port', String(port), '--auth', '--repl-set',
        process.argv.includes('--replicaset') ? 'authz' : '', '--bootstrap-user', 'beta_gate',
    ], {
        stdio: ['ignore', 'pipe', 'pipe'],
        env: { ...process.env, MULTIFORADB_BOOTSTRAP_PASSWORD: 'local_beta_gate' },
    });
    server.stdout.on('data', (chunk) => { log += chunk; });
    server.stderr.on('data', (chunk) => { log += chunk; });
    const exited = once(server, 'exit');
    try {
        const url = `mongodb://127.0.0.1:${port}/?directConnection=true&authSource=admin`;
        let ready = false;
        for (let attempt = 0; attempt < 30; attempt += 1) {
            assert.equal(server.exitCode, null, log);
            const client = new MongoClient(url, options);
            try {
                await client.connect();
                // The first user came from --bootstrap-user.
                await client.db('admin').command({ ping: 1 });
                ready = true;
                break;
            } catch (error) {
                if (typeof error.code === 'number') throw error;
            } finally { await client.close(); }
        }
        assert.ok(ready, `server did not become ready\n${log}`);
        const authenticated = new URL(url);
        authenticated.username = 'beta_gate';
        authenticated.password = 'local_beta_gate';
        const scripts = process.argv.includes('--security')
            ? [['security.js', '--multiforadb-policy']]
            : [['record.js', '--verify'], ['security.js', '--multiforadb-policy']];
        for (const [name, ...args] of scripts) {
            const gate = spawn(process.execPath, [path.join(__dirname, name), ...args], {
                env: { ...process.env, AUTHZ_REFERENCE_URL: '', AUTHZ_URL: authenticated.toString() },
                stdio: 'inherit',
            });
            const [code] = await once(gate, 'exit');
            assert.equal(code, 0, `${name} failed`);
        }

    } finally {
        if (server.exitCode === null) server.kill('SIGTERM');
        await exited;
        fs.rmSync(directory, { recursive: true, force: true });
    }
}

main().catch((error) => { console.error(error.stack); process.exitCode = 1; });
