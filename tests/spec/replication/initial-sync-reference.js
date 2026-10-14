// Initial sync/reference only; destroys only the fixture's own secondary volume.
const assert = require('node:assert/strict');
const { BSON, MongoClient } = require('../../e2e/node_modules/mongodb');
const { raw_reply } = require('./recovery-reference');
const { lsid } = require('../retryable/raw');
const concern = { w: 'majority', j: true, wtimeout: 5000 };
const pause = 'initialSyncHangAfterDataCloning';
const fixture_user = 'initialsync_reference_user';
const fixture_password = 'P4-reference-only-7';

async function uuid(client) {
    const [collection] = await client.db('p4_reference').listCollections({ name: 'items' })
        .toArray();
    assert(collection?.info?.uuid);
    return BSON.serialize({ uuid: collection.info.uuid });
}

async function credentials(ctx, index) {
    for (const wrong of [false, true]) {
        const client = new MongoClient(`mongodb://127.0.0.1:${ctx.ports[index]}/`, {
            directConnection: true, authSource: 'admin',
            auth: { username: fixture_user,
                password: wrong ? 'wrong-fixture-pwd' : fixture_password },
            serverSelectionTimeoutMS: 2000, connectTimeoutMS: 1000, socketTimeoutMS: 5000,
        });
        try {
            if (wrong) {
                await assert.rejects(client.connect(), error => error.code === 18);
            } else {
                await client.connect();
                assert.equal((await client.db('admin').command({ ping: 1 })).ok, 1);
            }
        } finally { await client.close(); }
    }
}

async function check_snapshot(ctx, index, expected_uuid, observe) {
    const client = ctx.clients[index];
    const db = client.db('p4_reference');
    assert.deepEqual(await uuid(client), expected_uuid);
    if (ctx.fault === '--inject-initialsync-index-loss') {
        await db.collection('items').dropIndex('value_1', { writeConcern: concern });
    }
    const indexes = await db.collection('items').listIndexes().toArray();
    assert(indexes.some(index => index.name === 'value_1' && index.unique));
    assert(indexes.some(index => index.name === 'tail_marker_1' && index.sparse));
    assert.equal((await db.collection('items').findOne({ _id: 'initial-tail' })).value, 900);
    assert.equal(await db.collection('items').findOne({ _id: 'w1-branch' }), null);
    assert.equal(await db.collection('recovery_losing_left').countDocuments(), 0);
    assert.equal(await db.collection('recovery_losing_right').countDocuments(), 0);
    const users = await client.db('admin').command({ usersInfo: fixture_user });
    assert.deepEqual(users.users[0].roles, [{ role: 'readWrite', db: 'p4_reference' }]);
    await credentials(ctx, index);
    observe('initial-sync-snapshot-and-tail', { sameCollectionUuid: true,
        uniqueIndex: true, tailIndex: true, tailDocument: 900, losingTransactionDocuments: 0,
        tailGrant: 'readWrite', correctPasswordAccepted: true, wrongPasswordCode: 18 });
}

async function check_history(ctx, index, observe) {
    const db = ctx.clients[index].db('p4_reference');
    const request = ctx.fault === '--inject-initialsync-reexecution' ?
        { ...ctx.recovery.retry, lsid: lsid(498) } : ctx.recovery.retry;
    const retry = await raw_reply(ctx, index, request);
    // Initial sync may retain session identity without the old oplog retry history.
    if (retry.ok === 1) {
        assert.deepEqual(retry.value, ctx.recovery.first.value);
        assert.deepEqual(retry.lastErrorObject, ctx.recovery.first.lastErrorObject);
    } else {
        assert.equal(retry.code, 217);
    }
    assert.equal((await db.collection('recovery_retry').findOne({ _id: 'counter' })).value, 100);
    const commit = await raw_reply(ctx, index, ctx.recovery.commit);
    assert.equal(commit.ok, 1);
    assert.equal((await db.collection('recovery_txn_left').findOne({ _id: 'left' })).value, 100);
    assert.equal(await db.collection('recovery_txn_right').countDocuments(), 1);
    observe('initial-sync-history', { retryOk: retry.ok, retryCode: retry.code || null,
        retryCodeName: retry.codeName || null, retryImage: retry.value?.value ?? null,
        currentValue: 100, repeatedCommit: commit.ok });
}

async function check_resume(ctx, index, observe) {
    const stream = ctx.clients[index].db('p4_reference').collection('streams').watch([], {
        resumeAfter: ctx.streams.token, maxAwaitTimeMS: 200,
    });
    ctx.open_streams.add(stream);
    let value;
    try {
        const event = await stream.tryNext();
        assert(event, 'old token must produce the retained event or an explicit history error');
        assert.equal(event.documentKey._id, 'stream-new');
        assert.deepEqual(BSON.serialize(event._id), BSON.serialize(ctx.streams.new_token));
        value = { resumed: true, code: null };
    } catch (error) {
        assert.equal(error.code, 286);
        value = { resumed: false, code: error.code, codeName: error.codeName };
    } finally {
        await stream.close();
        ctx.open_streams.delete(stream);
    }
    observe('initial-sync-old-resume-token', value);
}

async function run(ctx, next, index, observe, ops) {
    ctx.initial_sync_target = index;
    console.log('initial-sync: record UUID and create fixture user');
    const expected_uuid = await uuid(next.client);
    await next.client.db('admin').command({ createUser: fixture_user, pwd: fixture_password,
        roles: [{ role: 'read', db: 'p4_reference' }], writeConcern: concern });
    console.log('initial-sync: replace fixture secondary with empty volume');
    await ctx.clients[index].close();
    await ops.docker(['rm', '-f', ctx.names[index]]);
    await ops.docker(['volume', 'rm', ctx.volumes[index]]);
    await ops.launch(index, ['--setParameter', `failpoint.${pause}={"mode":"alwaysOn"}`]);
    console.log('initial-sync: connect to fresh process');
    await ops.connect(index);
    console.log('initial-sync: wait for after-clone failpoint');
    await ops.until('initial sync pauses after cloning', async () => {
        await ctx.clients[index].db('admin').command({ waitForFailPoint: pause,
            timesEntered: 1, maxTimeMS: 1000 });
        return true;
    }, 60000);
    console.log('initial-sync: after-clone failpoint confirmed');
    // Confirm the phase through waitForFailPoint; inspect role after releasing it.
    console.log('initial-sync: write tail document');
    await next.client.db('p4_reference').collection('items').insertOne(
        { _id: 'initial-tail', value: 900 }, { writeConcern: concern });
    console.log('initial-sync: build tail index with majority commit quorum');
    await next.client.db('p4_reference').collection('items').createIndex({ tail_marker: 1 },
        { sparse: true, name: 'tail_marker_1', writeConcern: concern, commitQuorum: 'majority' });
    console.log('initial-sync: update tail grant');
    await next.client.db('admin').command({ updateUser: fixture_user,
        roles: [{ role: 'readWrite', db: 'p4_reference' }], writeConcern: concern });
    observe('initial-sync-paused-after-clone', { barrierConfirmed: true, freshVolume: true,
        concurrentTailWrite: true, concurrentIndex: true, concurrentGrant: true });
    console.log('initial-sync: release barrier and await SECONDARY');
    await ctx.clients[index].db('admin').command({ configureFailPoint: pause, mode: 'off' });
    await ops.until('initial sync reaches SECONDARY with tail', async () => {
        const hello = await ctx.clients[index].db('admin').command({ hello: 1 });
        return hello.secondary && ctx.clients[index].db('p4_reference').collection('items')
            .findOne({ _id: 'initial-tail' });
    }, 60000);
    const status = await ctx.clients[index].db('admin').command({ replSetGetStatus: 1 });
    assert.equal(status.myState, 2);
    await ctx.clients[index].db('admin').command({ replSetStepUp: 1 });
    await ops.until('initial-sync member becomes primary', async () =>
        (await ctx.clients[index].db('admin').command({ hello: 1 })).isWritablePrimary);
    await check_snapshot(ctx, index, expected_uuid, observe);
    await check_history(ctx, index, observe);
    await check_resume(ctx, index, observe);
}

module.exports = { run };
