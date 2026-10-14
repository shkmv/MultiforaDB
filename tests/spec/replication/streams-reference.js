// Real mongod reference only. MultiforaDB's current feed cannot resume after restart.
const assert = require('node:assert/strict');
const { BSON } = require('../../e2e/node_modules/mongodb');
const concern = { w: 'majority', j: true, wtimeout: 5000 };

async function prepare(ctx, leader, observe, until) {
    await leader.client.db('p4_reference').createCollection('streams', { writeConcern: concern });
    const stream = ctx.cluster.db('p4_reference').collection('streams')
        .watch([], { maxAwaitTimeMS: 200 });
    ctx.open_streams.add(stream);
    await stream.tryNext(); // Establish the cursor before inserting the seed.
    await leader.client.db('p4_reference').collection('streams').insertOne(
        { _id: 'stream-seed', value: 1 }, { writeConcern: { ...concern, w: 3 } });
    const event = await until('seed change event', () => stream.tryNext());
    assert.equal(event.operationType, 'insert');
    assert.equal(event.documentKey._id, 'stream-seed');
    assert.equal(event.fullDocument.value, 1);
    assert(event._id && event.clusterTime);
    ctx.streams = { live: stream, token: event._id, cluster_time: event.clusterTime };
    observe('change-stream-seed', { operation: event.operationType,
        document: event.documentKey._id, tokenRecorded: true });
}

async function isolated(ctx, leader, observe) {
    await leader.client.db('p4_reference').collection('streams').insertOne(
        { _id: 'stream-losing', value: 2 }, { writeConcern: { w: 1, j: true } });
    assert(await leader.client.db('p4_reference').collection('streams')
        .findOne({ _id: 'stream-losing' }));
    const event = await ctx.streams.live.tryNext();
    assert.equal(event, null, 'a losing uncommitted branch must not publish a change');
    observe('change-stream-isolated-w1', { locallyVisible: true, eventVisible: false });
}

async function after_failover(ctx, next, observe, until) {
    const collection = next.client.db('p4_reference').collection('streams');
    assert.equal(await collection.findOne({ _id: 'stream-losing' }), null);
    await collection.insertOne({ _id: 'stream-new', value: 3 }, { writeConcern: concern });
    const live = await until('live stream resumes after election',
        () => ctx.streams.live.tryNext());
    assert.equal(live.operationType, 'insert');
    assert.equal(live.documentKey._id, 'stream-new');
    assert(live.clusterTime.compare(ctx.streams.cluster_time) > 0);
    const resume = ctx.fault === '--inject-resume-replay' ?
        { startAtOperationTime: ctx.streams.cluster_time } : { resumeAfter: ctx.streams.token };
    const resumed = collection.watch([], { ...resume, maxAwaitTimeMS: 200 });
    ctx.open_streams.add(resumed);
    try {
        const event = await until('saved-token stream resumes', () => resumed.tryNext());
        assert.equal(event.documentKey._id, 'stream-new');
        assert.deepEqual(BSON.serialize(event._id), BSON.serialize(live._id));
        assert.equal(await resumed.tryNext(), null, 'no duplicate or losing event');
    } finally {
        await resumed.close();
        ctx.open_streams.delete(resumed);
    }
    await ctx.streams.live.close();
    ctx.open_streams.delete(ctx.streams.live);
    ctx.streams.new_token = live._id;
    observe('change-stream-failover-resume', { liveDocument: live.documentKey._id,
        savedTokenDocument: 'stream-new', sameEventToken: true, losingEvent: false });
}

module.exports = { prepare, isolated, after_failover };
