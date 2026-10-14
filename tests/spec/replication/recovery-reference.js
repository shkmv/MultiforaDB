// Three-mongod observations used to review P4 recovery; never MultiforaDB passes.
const assert = require('node:assert/strict');
const { Raw, lsid, Long } = require('../retryable/raw');

const db_name = 'p4_reference';
const majority = { w: 'majority', j: true, wtimeout: 5000 };

// The driver replaces lsid/txnNumber. Send exact duplicate identities over OP_MSG.
async function raw_reply(ctx, index, command) {
    const raw = new Raw(ctx.ports[index]);
    let timer;
    try {
        const deadline = new Promise((_, reject) => {
            timer = setTimeout(() => {
                raw.sock?.destroy();
                reject(new Error('recovery reference raw command timed out'));
            }, 10000);
        });
        const request = (async () => {
            await raw.connect();
            // Raw.connect removes its startup listeners; keep later socket errors bounded.
            raw.sock.on('error', error => {
                raw.failed = error;
                for (const pending of raw.pending.splice(0)) pending.reject(error);
            });
            return raw.cmd(command);
        })();
        return await Promise.race([request, deadline]);
    } finally {
        clearTimeout(timer);
        if (raw.sock) raw.close();
    }
}

function retry_command(session, concern) {
    return { findAndModify: 'recovery_local', query: { _id: 'counter' },
        update: { $inc: { value: 1 } }, new: true, lsid: session,
        txnNumber: Long.fromNumber(1), stmtId: 0, writeConcern: concern, $db: db_name };
}

async function transaction(ctx, index, session, left, right, concern) {
    const fields = { lsid: session, txnNumber: Long.fromNumber(1), autocommit: false };
    for (const [collection, id, start] of [[left, 'left', true], [right, 'right', false]]) {
        const reply = await raw_reply(ctx, index, { insert: collection,
            documents: [{ _id: id, value: 1 }], ...fields,
            ...(start ? { startTransaction: true, readConcern: { level: 'snapshot' } } : {}),
            $db: db_name });
        assert.equal(reply.ok, 1);
        assert.equal(reply.n, 1);
        assert.equal(reply.writeErrors, undefined);
    }
    const commit = { commitTransaction: 1, ...fields, writeConcern: concern, $db: 'admin' };
    const reply = await raw_reply(ctx, index, commit);
    assert.equal(reply.ok, 1);
    assert.equal(reply.writeConcernError, undefined);
    return commit;
}

async function prepare(ctx, leader, observe) {
    const db = leader.client.db(db_name);
    for (const name of ['recovery_local', 'recovery_txn_left', 'recovery_txn_right',
        'recovery_losing_left', 'recovery_losing_right', 'recovery_pending']) {
        await db.createCollection(name, { writeConcern: majority });
    }
    await db.collection('recovery_local').insertOne({ _id: 'counter', value: 0 },
        { writeConcern: { w: 3, j: true, wtimeout: 5000 } });
    // A separate namespace lets the majority retry image differ from current data.
    const retry = retry_command(lsid(401), majority);
    retry.findAndModify = 'recovery_retry';
    await db.collection('recovery_retry').insertOne({ _id: 'counter', value: 0 },
        { writeConcern: majority });
    const first = await raw_reply(ctx, leader.index, retry);
    assert.equal(first.ok, 1);
    assert.equal(first.writeConcernError, undefined);
    assert.equal(first.value.value, 1);
    const commit = await transaction(ctx, leader.index, lsid(402),
        'recovery_txn_left', 'recovery_txn_right', majority);
    const pending_fields = { lsid: lsid(403), txnNumber: Long.fromNumber(1), autocommit: false };
    const pending = await raw_reply(ctx, leader.index, { insert: 'recovery_pending',
        documents: [{ _id: 'pending', value: 1 }], ...pending_fields,
        startTransaction: true, readConcern: { level: 'snapshot' }, $db: db_name });
    assert.equal(pending.ok, 1);
    assert.equal(pending.writeErrors, undefined);
    assert.equal(await db.collection('recovery_pending').countDocuments(), 0);
    await db.collection('recovery_retry').updateOne({ _id: 'counter' }, { $set: { value: 100 } },
        { writeConcern: { w: 3, j: true, wtimeout: 5000 } });
    await db.collection('recovery_txn_left').updateOne({ _id: 'left' }, { $set: { value: 100 } },
        { writeConcern: { w: 3, j: true, wtimeout: 5000 } });
    ctx.recovery = { retry, first, commit, pending_fields, local_session: lsid(404) };
    observe('recovery-seed', { retryImage: first.value.value, currentValue: 100,
        transactionCommitted: true, uncommittedVisible: false });
}

async function isolated(ctx, leader, observe) {
    const db = leader.client.db(db_name);
    const retry = retry_command(ctx.recovery.local_session, { w: 1, j: true });
    const first = await raw_reply(ctx, leader.index, retry);
    assert.equal(first.ok, 1);
    assert.equal(first.value.value, 1);
    ctx.recovery.local_retry = retry;
    ctx.recovery.losing_commit = await transaction(ctx, leader.index, lsid(405),
        'recovery_losing_left', 'recovery_losing_right', { w: 1, j: true });
    const visible = await db.command({ find: 'recovery_local', filter: { _id: 'counter' },
        readConcern: { level: 'majority' }, maxTimeMS: 3000 });
    assert.equal(visible.cursor.firstBatch[0].value, 0);
    assert.equal(await db.collection('recovery_losing_left').countDocuments(), 1);
    assert.equal(await db.collection('recovery_losing_right').countDocuments(), 1);
    observe('isolated-retry-and-transaction', { localRetryImage: first.value.value,
        majorityCounter: visible.cursor.firstBatch[0].value, w1TransactionDocuments: 2 });
}

async function after_failover(ctx, next, observe) {
    const db = next.client.db(db_name);
    const retry_request = ctx.fault === '--inject-retry-reexecution' ?
        { ...ctx.recovery.retry, lsid: lsid(499) } : ctx.recovery.retry;
    const retry = await raw_reply(ctx, next.index, retry_request);
    assert.equal(retry.ok, 1);
    assert.deepEqual(retry.value, ctx.recovery.first.value);
    assert.deepEqual(retry.lastErrorObject, ctx.recovery.first.lastErrorObject);
    assert.equal((await db.collection('recovery_retry').findOne({ _id: 'counter' })).value, 100);
    const commit = await raw_reply(ctx, next.index, ctx.recovery.commit);
    assert.equal(commit.ok, 1);
    assert.equal(commit.writeConcernError, undefined);
    if (ctx.fault === '--inject-partial-transaction') {
        await db.collection('recovery_txn_right').deleteMany({}, { writeConcern: majority });
    }
    assert.equal((await db.collection('recovery_txn_left').findOne({ _id: 'left' })).value, 100);
    assert.equal(await db.collection('recovery_txn_right').countDocuments(), 1);
    const pending = await raw_reply(ctx, next.index, { commitTransaction: 1,
        ...ctx.recovery.pending_fields, writeConcern: majority, $db: 'admin' });
    assert.equal(pending.code, 251);
    assert(pending.errorLabels?.includes('TransientTransactionError'));
    assert.equal(await db.collection('recovery_pending').countDocuments(), 0);
    observe('majority-history-after-failover', { retryImage: retry.value.value,
        currentValue: 100, repeatedCommit: commit.ok, changedTransactionValue: 100,
        pendingCommitCode: pending.code, pendingLabels: pending.errorLabels });
    assert.equal((await db.collection('recovery_local').findOne({ _id: 'counter' })).value, 0);
    assert.equal(await db.collection('recovery_losing_left').countDocuments(), 0);
    assert.equal(await db.collection('recovery_losing_right').countDocuments(), 0);
    const losing = await raw_reply(ctx, next.index, ctx.recovery.losing_commit);
    assert.equal(losing.code, 251);
    if (ctx.fault === '--inject-stale-rollback-history') {
        await raw_reply(ctx, next.index, { ...ctx.recovery.local_retry,
            writeConcern: majority });
    }
    // Different post-image exposes stale retry metadata, even if old data was rolled back.
    await db.collection('recovery_local').updateOne({ _id: 'counter' }, { $set: { value: 10 } },
        { writeConcern: majority });
    const command = { ...ctx.recovery.local_retry, writeConcern: majority };
    const rerun = await raw_reply(ctx, next.index, command);
    assert.equal(rerun.ok, 1);
    assert.equal(rerun.writeConcernError, undefined);
    assert.equal(rerun.value.value, 11);
    const repeat = await raw_reply(ctx, next.index, command);
    assert.deepEqual(repeat.value, rerun.value);
    assert.equal((await db.collection('recovery_local').findOne({ _id: 'counter' })).value, 11);
    observe('losing-history-after-failover', { w1TransactionDocuments: 0,
        repeatedLosingCommitCode: losing.code, rerunImage: rerun.value.value,
        repeatedImage: repeat.value.value, currentValue: 11 });
}

async function after_rejoin(ctx, old_index, observe) {
    const db = ctx.clients[old_index].db(db_name);
    const retry = await db.collection('recovery_retry').findOne({ _id: 'counter' });
    const local = await db.collection('recovery_local').findOne({ _id: 'counter' });
    assert.equal(retry.value, 100);
    assert.equal(local.value, 11);
    assert.equal(await db.collection('recovery_losing_left').countDocuments(), 0);
    assert.equal(await db.collection('recovery_losing_right').countDocuments(), 0);
    assert.equal(await db.collection('recovery_pending').countDocuments(), 0);
    observe('recovery-old-primary-rejoin', { majorityRetryValue: retry.value,
        newBranchValue: local.value, losingTransactionDocuments: 0, pendingDocuments: 0 });
}

module.exports = { prepare, isolated, after_failover, after_rejoin, raw_reply };
