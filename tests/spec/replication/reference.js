// P4 reference observations only. This does not claim MultiforaDB replication.
const assert = require('assert');
const fs = require('fs');
const path = require('path');
const { execFile } = require('child_process');
const { promisify } = require('util');
const { MongoClient } = require('../../e2e/node_modules/mongodb');
const recovery = require('./recovery-reference');
const streams = require('./streams-reference');
const initial_sync = require('./initial-sync-reference');

const exec_file = promisify(execFile);
const port_base = Number(process.env.P4_PORT_BASE || 27310);
assert(Number.isInteger(port_base) && port_base > 1024 && port_base < 65533);
const prefix = `multiforadb-p4-ref-${process.pid}-${Date.now()}`;
const fault = process.argv[2] || '';
assert(process.argv.length <= 3 && ['', '--inject-retry-reexecution',
    '--inject-partial-transaction', '--inject-stale-rollback-history',
    '--inject-resume-replay', '--inject-initialsync-index-loss',
    '--inject-initialsync-reexecution'].includes(fault));
const report = process.env.P4_REPORT || `/tmp/${prefix}.json`;
const ctx = {
    image: process.env.P4_MONGO_IMAGE || 'mongo:8.3.9',
    set: 'multifora_p4_reference',
    ports: [0, 1, 2].map((index) => port_base + index),
    names: [0, 1, 2].map((index) => `${prefix}-${index}`),
    volumes: [0, 1, 2].map((index) => `${prefix}-data-${index}`),
    clients: [], observations: [], interrupted: false, fault, open_streams: new Set(),
};
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
process.once('SIGINT', () => { ctx.interrupted = true; });
process.once('SIGTERM', () => { ctx.interrupted = true; });

async function docker(args) {
    return (await exec_file('docker', args, { timeout: 45000, maxBuffer: 1 << 20 })).stdout.trim();
}

function observe(name, value) {
    ctx.observations.push({ name, value });
    fs.mkdirSync(path.dirname(report), { recursive: true });
    fs.writeFileSync(report, JSON.stringify({ reference: ctx.version, resourcePrefix: prefix,
        ports: ctx.ports, image: ctx.image,
        imageId: ctx.image_id, fault: ctx.fault,
        observations: ctx.observations }, null, 2) + '\n');
    console.log(`observed ${name}: ${JSON.stringify(value)}`);
}

async function until(label, fn, timeout_ms = 30000) {
    const end_ms = Date.now() + timeout_ms;
    let last;
    while (Date.now() < end_ms) {
        if (ctx.interrupted) throw new Error('reference interrupted');
        try { const result = await fn(); if (result) return result; }
        catch (error) { last = error; }
        await sleep(100);
    }
    throw new Error(`${label} timed out: ${last?.message || 'condition not met'}`);
}

async function launch(index, parameters = []) {
    await docker(['run', '-d', '--rm', '--name', ctx.names[index], '--network', 'host',
        '--memory', '768m', '--cpus', '1', '-v', `${ctx.volumes[index]}:/data/db`,
        ctx.image, 'mongod', '--port', String(ctx.ports[index]), '--bind_ip', '127.0.0.1',
        '--replSet', ctx.set, '--oplogSize', '128', '--wiredTigerCacheSizeGB', '0.25',
        '--setParameter', 'enableTestCommands=1',
        '--setParameter', 'diagnosticDataCollectionEnabled=false', ...parameters]);
}

async function connect(index) {
    const client = new MongoClient(`mongodb://127.0.0.1:${ctx.ports[index]}/`, {
        directConnection: true, retryWrites: false, readPreference: 'secondaryPreferred',
        serverSelectionTimeoutMS: 1000, connectTimeoutMS: 1000, socketTimeoutMS: 7000,
    });
    ctx.clients[index] = client;
    await until(`member ${index} startup`, async () => {
        await client.connect(); return client.db('admin').command({ ping: 1 });
    });
}

async function topology() {
    return Promise.all(ctx.clients.map(async (client, index) => {
        try { return { index, hello: await client.db('admin').command({ hello: 1 }) }; }
        catch (_) { return { index, hello: {} }; }
    }));
}

async function primary(exclude = -1) {
    return until('primary election', async () => {
        const members = await topology();
        const leader = members.find((member) => member.index !== exclude &&
            member.hello.isWritablePrimary);
        return leader ? { index: leader.index, client: ctx.clients[leader.index] } : null;
    });
}

// The driver throws writeConcernError even when the command applied its write.
// Keep the server's actual reply, rather than losing the successful n/ok fields.
async function command_reply(client, db, command) {
    try { return await client.db(db).command(command); }
    catch (error) {
        if (error.result?.ok === 1 && error.result.writeConcernError) return error.result;
        throw error;
    }
}

async function bootstrap() {
    ctx.image_id = await docker(['image', 'inspect', ctx.image, '--format', '{{.Id}}']);
    for (let index = 0; index < 3; index++) { await launch(index); await connect(index); }
    await ctx.clients[0].db('admin').command({ replSetInitiate: {
        _id: ctx.set, members: ctx.ports.map((port, _id) => ({ _id, host: `127.0.0.1:${port}` })),
        settings: { electionTimeoutMillis: 2000, heartbeatIntervalMillis: 500 },
    } });
    const leader = await primary();
    ctx.version = (await leader.client.db('admin').command({ buildInfo: 1 })).version;
    const roles = await until('two secondaries', async () => {
        const members = await topology();
        return members.filter((member) => member.hello.secondary).length === 2 ? members : null;
    });
    const seeds = ctx.ports.map((port) => `127.0.0.1:${port}`).join(',');
    ctx.cluster = new MongoClient(`mongodb://${seeds}/?replicaSet=${ctx.set}`, {
        serverSelectionTimeoutMS: 15000, connectTimeoutMS: 1000, socketTimeoutMS: 7000,
    });
    await ctx.cluster.connect();
    await until('driver discovery', () => ctx.cluster.topology.description.servers.size === 3);
    observe('topology', { primary: roles.filter((member) => member.hello.isWritablePrimary).length,
        secondary: roles.filter((member) => member.hello.secondary).length,
        discoveredHosts: ctx.cluster.topology.description.servers.size });
    return leader;
}

async function data_gate(leader) {
    const db = leader.client.db('p4_reference');
    await db.collection('items').insertOne({ _id: 'durable', value: 1 },
        { writeConcern: { w: 3, j: true, wtimeout: 5000 } });
    await db.collection('items').createIndex({ value: 1 }, { unique: true,
        writeConcern: { w: 'majority', wtimeout: 5000 } });
    const copies = await Promise.all(ctx.clients.map(async (client) => {
        const collection = client.db('p4_reference').collection('items');
        await until('replicated seed', () => collection.findOne({ _id: 'durable' }));
        return { value: (await collection.findOne({ _id: 'durable' })).value,
            uniqueIndex: (await collection.listIndexes().toArray()).some((index) => index.unique) };
    }));
    assert(copies.every((copy) => copy.value === 1 && copy.uniqueIndex));
    observe('w3-data-and-indexes', copies);
    const follower = ctx.clients.find((_, index) => index !== leader.index);
    let refusal;
    try { await follower.db('p4_reference').command({ insert: 'items',
        documents: [{ _id: 'secondary-write', value: 2 }], writeConcern: { w: 1 } }); }
    catch (error) { refusal = { code: error.code, codeName: error.codeName }; }
    assert(refusal);
    observe('secondary-write-refusal', refusal);
    const impossible = await command_reply(leader.client, 'p4_reference', { insert: 'items',
        documents: [{ _id: 'impossible-w4', value: 4 }],
        writeConcern: { w: 4, wtimeout: 500 } });
    observe('unsatisfiable-w4', { ok: impossible.ok, n: impossible.n,
        writeConcernError: impossible.writeConcernError?.code,
        locallyVisible: !!await db.collection('items').findOne({ _id: 'impossible-w4' }) });
}

async function failpoint(index, name, enabled) {
    const reply = await ctx.clients[index].db('admin').command({ configureFailPoint: name,
        mode: enabled ? 'alwaysOn' : 'off' });
    if (enabled && name === 'stopReplProducer') {
        await ctx.clients[index].db('admin').command({ waitForFailPoint: name,
            timesEntered: Number(reply.count) + 1, maxTimeMS: 5000 });
    }
    return reply;
}

async function applied_gate(leader) {
    const followers = [0, 1, 2].filter((index) => index !== leader.index);
    const barriers = [];
    for (const index of followers) barriers.push(await failpoint(index, 'rsSyncApplyStop', true));
    try {
        await leader.client.db('p4_reference').command({ insert: 'items',
            documents: [{ _id: 'apply-barrier', value: 9 }], writeConcern: { w: 1 } });
        for (let offset = 0; offset < followers.length; offset++) {
            await ctx.clients[followers[offset]].db('admin').command({
                waitForFailPoint: 'rsSyncApplyStop',
                timesEntered: Number(barriers[offset].count) + 1,
                maxTimeMS: 10000,
            });
        }
        const reply = await command_reply(leader.client, 'p4_reference', { insert: 'items',
            documents: [{ _id: 'paused-apply', value: 5 }],
            writeConcern: { w: 'majority', j: true, wtimeout: 2000 } });
        const reads = await Promise.all(followers.map(async (index) => ({
            document: !!await ctx.clients[index].db('p4_reference').collection('items')
                .findOne({ _id: 'paused-apply' }),
            oplog: !!await ctx.clients[index].db('local').collection('oplog.rs')
                .findOne({ ns: 'p4_reference.items', 'o._id': 'paused-apply' }),
        })));
        observe('majority-durable-versus-applied', { ok: reply.ok,
            writeConcernError: reply.writeConcernError?.code || null, followers: reads });
    } finally {
        for (const index of followers) await failpoint(index, 'rsSyncApplyStop', false);
    }
    for (const index of followers) await until('apply resumed', () => ctx.clients[index]
        .db('p4_reference').collection('items').findOne({ _id: 'paused-apply' }));
}

async function rollback_gate(leader) {
    const followers = [0, 1, 2].filter((index) => index !== leader.index);
    for (const index of followers) await failpoint(index, 'stopReplProducer', true);
    await recovery.isolated(ctx, leader, observe);
    await streams.isolated(ctx, leader, observe);
    const db = leader.client.db('p4_reference');
    const local = await db.command({ insert: 'items', documents: [{ _id: 'w1-branch', value: 6 }],
        writeConcern: { w: 1, j: true } });
    const timed_out = await command_reply(leader.client, 'p4_reference', {
        insert: 'items', documents: [{ _id: 'timeout-branch', value: 7 }],
        writeConcern: { w: 'majority', j: true, wtimeout: 500 } });
    observe('paused-replication-local-writes', { w1: local.ok,
        timeoutCode: timed_out.writeConcernError?.code,
        timeoutWritePresent: !!await db.collection('items').findOne({ _id: 'timeout-branch' }) });
    assert.strictEqual(local.ok, 1);
    assert(timed_out.writeConcernError);
    await docker(['kill', '--signal=KILL', ctx.names[leader.index]]);
    const next = await primary(leader.index);
    for (const index of followers) await failpoint(index, 'stopReplProducer', false);
    const data = next.client.db('p4_reference').collection('items');
    const selected = await ctx.cluster.db('admin').command({ hello: 1 });
    const failed_over = { primaryChanged: next.index !== leader.index,
        driverSelectedNewPrimary: selected.me === `127.0.0.1:${ctx.ports[next.index]}`,
        majoritySeedPresent: !!await data.findOne({ _id: 'durable' }),
        w1BranchPresent: !!await data.findOne({ _id: 'w1-branch' }),
        timeoutBranchPresent: !!await data.findOne({ _id: 'timeout-branch' }) };
    assert(failed_over.primaryChanged && failed_over.driverSelectedNewPrimary);
    assert(failed_over.majoritySeedPresent && !failed_over.w1BranchPresent);
    assert(!failed_over.timeoutBranchPresent);
    observe('failover', failed_over);
    await recovery.after_failover(ctx, next, observe);
    await streams.after_failover(ctx, next, observe, until);
    await data.insertOne({ _id: 'after-election', value: 8 },
        { writeConcern: { w: 'majority', j: true, wtimeout: 5000 } });
    await ctx.clients[leader.index].close();
    await until('killed container removed', async () => {
        try { await docker(['inspect', ctx.names[leader.index]]); return false; }
        catch (_) { return true; }
    });
    await launch(leader.index); await connect(leader.index);
    await until('old primary caught up', async () => {
        const hello = await ctx.clients[leader.index].db('admin').command({ hello: 1 });
        return hello.secondary && ctx.clients[leader.index].db('p4_reference')
            .collection('items').findOne({ _id: 'after-election' });
    });
    const old = ctx.clients[leader.index].db('p4_reference').collection('items');
    const rejoined = { seedPresent: !!await old.findOne({ _id: 'durable' }),
        w1BranchPresent: !!await old.findOne({ _id: 'w1-branch' }),
        timeoutBranchPresent: !!await old.findOne({ _id: 'timeout-branch' }),
        newMajorityWritePresent: !!await old.findOne({ _id: 'after-election' }) };
    assert(rejoined.seedPresent && rejoined.newMajorityWritePresent);
    assert(!rejoined.w1BranchPresent && !rejoined.timeoutBranchPresent);
    observe('old-primary-rejoin', rejoined);
    await recovery.after_rejoin(ctx, leader.index, observe);
    return { next, old_index: leader.index };
}

async function cleanup() {
    await Promise.allSettled([...ctx.open_streams].map(stream => stream.close()));
    if (ctx.cluster) await ctx.cluster.close();
    await Promise.allSettled(ctx.clients.map((client) => client.close()));
    for (const name of ctx.names) await docker(['rm', '-f', name]).catch(() => {});
    for (const volume of ctx.volumes) await docker(['volume', 'rm', volume]).catch(() => {});
}

(async () => {
    console.log(`reference resource prefix: ${prefix}`);
    try {
        const leader = await bootstrap();
        await data_gate(leader);
        await applied_gate(leader);
        await recovery.prepare(ctx, leader, observe);
        await streams.prepare(ctx, leader, observe, until);
        const { next, old_index } = await rollback_gate(leader);
        await initial_sync.run(ctx, next, old_index, observe,
            { docker, launch, connect, until });
        console.log(`P4_REFERENCE_OK: ${ctx.observations.length} observations, ${report}`);
    } catch (error) {
        if (ctx.initial_sync_target !== undefined) {
            const logs = await docker(['logs', '--tail', '20',
                ctx.names[ctx.initial_sync_target]]).catch(() => '');
            for (const line of logs.split('\n')) {
                try { console.error('initial-sync diagnostic:', JSON.parse(line).msg); }
                catch (_) { /* Only messages, never command/credential attributes. */ }
            }
        }
        throw error;
    } finally { await cleanup(); }
})().catch((error) => { console.error(error); process.exitCode = 1; });
