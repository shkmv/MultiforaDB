// Same established compare.js workload, alternating before/after P2 binaries.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const { MongoClient } = require('../../e2e/node_modules/mongodb');
const root = path.resolve(__dirname, '../../..');
const baseline = process.env.AUTHZ_BASELINE_BIN;
assert.ok(baseline, 'AUTHZ_BASELINE_BIN must name the pre-P2 ReleaseFast binary');
const candidate = process.env.AUTHZ_BIN || path.join(root, 'zig-out/bin/multiforadb');
const port = Number(process.env.AUTHZ_BENCH_PORT || 27068);
const options = { serverSelectionTimeoutMS: 300, timeoutMS: 10000 };
const results = [];

async function focused(url) {
    const client = await new MongoClient(url.toString(), options).connect();
    try {
        const collection = client.db('focused').collection('c');
        const payload = 'x'.repeat(850);
        for (let start = 0; start < 16000; start += 500) {
            await collection.insertMany(Array.from({ length: 500 }, (_, i) => ({
                _id: start + i, payload,
            })), { writeConcern: { w: 1, j: true } });
        }
        const times = [];
        for (let i = 0; i < 520; i += 1) {
            const started = process.hrtime.bigint();
            const docs = await collection.find({}).sort({ _id: -1 }).limit(20).toArray();
            const elapsed = Number(process.hrtime.bigint() - started) / 1000;
            assert.equal(docs.length, 20);
            assert.equal(docs[0]._id, 15999);
            if (i >= 20) times.push(elapsed);
        }
        times.sort((a, b) => a - b);
        return { median_us: times[250], p95_us: times[475],
            mean_us: times.reduce((sum, value) => sum + value, 0) / times.length };
    } finally { await client.close(); }
}

async function run(binary, label, auth, round) {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'multiforadb-authz-bench-'));
    let log = '';
    // The candidate makes its first user from --bootstrap-user; the pre-P2
    // baseline predates the flag and still takes an unauthenticated createUser.
    const bootstrap = auth && label !== 'baseline';
    const server = spawn(binary, [
        '--db', path.join(directory, 'data.log'), '--port', String(port), '--repl-set', '',
        ...(auth ? ['--auth'] : []),
        ...(bootstrap ? ['--bootstrap-user', 'authz_bench'] : []),
    ], { env: { ...process.env, MULTIFORADB_BOOTSTRAP_PASSWORD: 'local_bench_password' } });
    const exited = once(server, 'exit');
    server.stdout.on('data', (data) => { log += data; });
    server.stderr.on('data', (data) => { log += data; });
    const url = new URL(`mongodb://127.0.0.1:${port}/?directConnection=true&authSource=admin`);
    try {
        let ready = false;
        for (let attempt = 0; attempt < 30; attempt += 1) {
            assert.equal(server.exitCode, null, log);
            const client = new MongoClient(url.toString(), options);
            try {
                await client.connect();
                if (auth && !bootstrap) await client.db('admin').command({
                    createUser: 'authz_bench', pwd: 'local_bench_password',
                    roles: label === 'baseline' ? [] : ['root'],
                });
                ready = true;
                break;
            } catch (error) { if (typeof error.code === 'number') throw error; }
            finally { await client.close(); }
        }
        assert.ok(ready, log);
        if (auth) { url.username = 'authz_bench'; url.password = 'local_bench_password'; }
        if (process.argv.includes('--focus')) {
            results.push({ label, auth, round, focused: await focused(url) });
            console.log(`${label} auth=${auth} round=${round} focused complete`);
            return;
        }
        const benchmark = spawn(process.execPath, [
            path.join(root, 'tests/e2e/compare.js'), '--url', url.toString(),
            '--label', label, '--size', '16m', '--doc-size', '1k',
        ]);
        let output = '';
        benchmark.stdout.on('data', (data) => { output += data; });
        benchmark.stderr.on('data', (data) => { output += data; });
        const [code] = await once(benchmark, 'exit');
        assert.equal(code, 0, output);
        assert.ok(output.includes('round-trip sanity\tok'), output);
        results.push({ label, auth, round, output });
        console.log(`${label} auth=${auth} round=${round} complete`);
    } finally {
        if (server.exitCode === null) server.kill('SIGTERM');
        await exited;
        fs.rmSync(directory, { recursive: true, force: true });
    }
}

async function main() {
    const rounds = Number(process.env.AUTHZ_BENCH_ROUNDS || 3);
    for (const auth of [false, true]) for (let round = 0; round < rounds; round += 1) {
        // Alternate pair order to reduce warm-up/order bias.
        const pair = round % 2 ? [[candidate, 'candidate'], [baseline, 'baseline']]
            : [[baseline, 'baseline'], [candidate, 'candidate']];
        for (const [binary, label] of pair) await run(binary, label, auth, round);
    }
    const report = process.env.AUTHZ_BENCH_REPORT || '/tmp/multiforadb-p2-benchmark.json';
    fs.writeFileSync(report, JSON.stringify({ baselineCommit: 'b276ade', size: '16m', docSize: '1k', runs: results }, null, 2) + '\n');
    console.log(`saved ${results.length} measured runs to ${report}`);
}

main().catch((error) => { console.error(error.stack); process.exitCode = 1; });
