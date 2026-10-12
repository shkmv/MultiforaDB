// Deployment gate: build deploy/Dockerfile first, then run this against Docker.
// Uses a fresh named volume and only removes resources created by this run.
//   DOCKER_IMAGE=multiforadb:beta-check node tests/e2e/docker.js
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const path = require('node:path');
const { MongoClient } = require(path.join(__dirname, 'node_modules', 'mongodb'));

const image = process.env.DOCKER_IMAGE || 'multiforadb:beta-check';
const port = Number(process.env.DOCKER_PORT || 27064);
const name = `multiforadb-deploy-${process.pid}`;
const volume = `${name}-data`;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
let checks = 0;
let client;
let created = false;
let created_volume = false;

function docker(...args) {
    return execFileSync('docker', args, { encoding: 'utf8', timeout: 60000 }).trim();
}

function check(label, condition) {
    assert.ok(condition, label);
    checks += 1;
    console.log(`PASS ${label}`);
}

function inspect() {
    return JSON.parse(docker('inspect', name))[0];
}

async function connect() {
    for (let attempt = 0; attempt < 40; attempt += 1) {
        const candidate = new MongoClient(
            `mongodb://127.0.0.1:${port}/?directConnection=true&retryWrites=false`,
            { serverSelectionTimeoutMS: 500, timeoutMS: 5000 },
        );
        try {
            await candidate.connect();
            await candidate.db('admin').command({ ping: 1 });
            return candidate;
        } catch (error) {
            await candidate.close();
            if (!inspect().State.Running) throw new Error(docker('logs', name));
            await sleep(100);
        }
    }
    throw new Error('container did not become ready');
}

async function verify_data(label, count) {
    const collection = client.db('deploy_gate').collection('docs');
    check(`${label}: document count`, await collection.countDocuments({}) === count);
    check(`${label}: original document`, (await collection.findOne({ _id: 7 }))?.value === 7);
    const indexes = await collection.listIndexes().toArray();
    check(`${label}: unique index`, indexes.some((index) =>
        index.name === 'value_1' && index.unique));
    let duplicate;
    try { await collection.insertOne({ _id: 999, value: 7 }); }
    catch (error) { duplicate = error.code; }
    check(`${label}: uniqueness enforced`, duplicate === 11000);
}

async function verify_auth(label) {
    // The container runs without --auth, but a client supplying credentials
    // still performs SCRAM. A fresh connection proves the checkpoint retained
    // the credential, rather than reusing an already authenticated socket.
    const authenticated = new MongoClient(
        `mongodb://docker_gate:local_password@127.0.0.1:${port}/` +
        '?authSource=admin&directConnection=true&retryWrites=false',
        { serverSelectionTimeoutMS: 3000, timeoutMS: 5000 },
    );
    try {
        await authenticated.connect();
        const result = await authenticated.db('admin').command({ ping: 1 });
        check(`${label}: SCRAM user retained`, result.ok === 1);
    } finally { await authenticated.close(); }
}

async function clean_stop(label, leave_client_open) {
    if (!leave_client_open) await client.close();
    const started_ms = Date.now();
    docker('stop', '--time', '20', name);
    const state = inspect().State;
    check(`${label}: exit code 0`, state.ExitCode === 0);
    check(`${label}: bounded drain`, Date.now() - started_ms < 19000);
    check(`${label}: no OOM`, !state.OOMKilled);
    await client.close();
    client = undefined;
}

async function main() {
    const image_config = JSON.parse(docker('image', 'inspect', image))[0].Config;
    check('image runs as nobody', image_config.User === '65534:65534');
    docker('volume', 'create', volume);
    created_volume = true;
    docker('run', '--detach', '--name', name, '--publish', `127.0.0.1:${port}:27017`,
        '--volume', `${volume}:/data`, image);
    created = true;
    client = await connect();
    const state = inspect();
    check('fresh named volume is writable', state.State.Running);
    check('published only on loopback', state.NetworkSettings.Ports['27017/tcp'].every((p) =>
        p.HostIp === '127.0.0.1'));
    const collection = client.db('deploy_gate').collection('docs');
    await collection.createIndex({ value: 1 }, { unique: true });
    await collection.insertMany(Array.from({ length: 50 }, (_, i) => ({ _id: i, value: i })));
    const user = await client.db('admin').command({
        createUser: 'docker_gate', pwd: 'local_password', roles: [],
    });
    check('test user created', user.ok === 1);
    await verify_data('initial write', 50);
    // Keep a driver pool connected: docker stop must reach the server at PID 1
    // and finish its bounded drain without Docker resorting to SIGKILL.
    await clean_stop('SIGTERM with idle client', true);
    docker('start', name);
    client = await connect();
    await verify_data('clean restart', 50);
    await verify_auth('clean restart');
    await client.db('deploy_gate').collection('docs').insertMany(
        Array.from({ length: 50 }, (_, i) => ({ _id: i + 50, value: i + 50 })),
    );
    docker('kill', '--signal', 'KILL', name);
    check('SIGKILL observed', inspect().State.ExitCode === 137);
    await client.close();
    client = undefined;
    docker('start', name);
    client = await connect();
    await verify_data('crash restart', 100);
    await verify_auth('crash restart');
    await clean_stop('SIGTERM after recovery', false);
    console.log(`${checks}/${checks} checks passed\nDOCKER_OK`);
}

main().catch((error) => {
    console.error(error.stack);
    process.exitCode = 1;
}).finally(async () => {
    if (client) await client.close();
    if (created) docker('rm', '--force', name);
    if (created_volume) docker('volume', 'rm', volume);
});
