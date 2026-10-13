// Record/replay observable authorization, ownership and revocation behavior.
// Uses only disposable authz_isolation/authz_foreign databases and named users.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const { MongoClient, Binary, Long } = require('../../e2e/node_modules/mongodb');
const { AuthRaw, bytes } = require('./raw');
const { lsid } = require('../retryable/raw');
const database = 'authz_isolation';
const foreign = 'authz_foreign';
const password = 'local_isolation_test';
const output = [];
const rawClients = [];

function result(reply) {
    if (reply.ok !== 1) return { ok: false, code: reply.code };
    if (reply.writeErrors?.length) return { ok: false, code: reply.writeErrors[0].code };
    return { ok: true };
}

function observe(name, value) { output.push({ name, value }); }
async function command(raw, name, doc, db = database) {
    const reply = await raw.cmd({ ...doc, $db: db });
    observe(name, result(reply));
    return reply;
}

async function connect(port, name, secret = password) {
    const raw = await new AuthRaw(port).connect();
    rawClients.push(raw);
    return raw.authenticate(name, secret);
}

async function main() {
    const recording = process.argv.includes('--record');
    const url = process.env.AUTHZ_REFERENCE_URL || process.env.AUTHZ_URL;
    assert.ok(url, 'AUTHZ_REFERENCE_URL or AUTHZ_URL is required');
    const admin = await new MongoClient(url, { serverSelectionTimeoutMS: 3000, timeoutMS: 10000 }).connect();
    const port = Number(new URL(url).port || 27017);
    const role = (name, db = database) => ({ role: name, db });
    const setRoles = (user, roles) => admin.db('admin').command({ updateUser: user, roles });
    try {
        for (const db of [database, foreign]) {
            await admin.db(db).dropDatabase();
            await admin.db(db).collection('c').insertMany([
                { _id: 1, v: 1 }, { _id: 2, v: 2 }, { _id: 3, v: 3 },
            ]);
        }
        for (const [user, roles] of [
            ['isolation_read', [role('read')]], ['isolation_other', [role('read')]],
            ['isolation_write', [role('readWrite')]], ['isolation_none', []],
            ['isolation_multi', [role('read'), role('read', foreign)]],
            ['isolation=reader,name', [role('read')]],
            ['isolation_partial', []],
        ]) {
            try { await admin.db('admin').command({ dropUser: user }); }
            catch (error) { if (error.code !== 11) throw error; }
            await admin.db('admin').command({ createUser: user, pwd: password, roles });
        }
        const read = await connect(port, 'isolation_read');
        const same = await connect(port, 'isolation_read');
        const other = await connect(port, 'isolation_other');
        const write = await connect(port, 'isolation_write');
        const none = await connect(port, 'isolation_none');
        const multi = await connect(port, 'isolation_multi');
        const escaped = await connect(port, 'isolation=reader,name');
        await command(escaped, 'SCRAM username escapes retain the plain principal', { find: 'c', filter: {} });
        let missingCode;
        try { await connect(port, 'isolation_missing_user', ''); }
        catch (error) { missingCode = error.code; }
        observe('missing user cannot prove an empty password', missingCode);
        await command(read, 'readonly insert denied', { insert: 'c', documents: [{ _id: 99 }] });
        observe('denied write left no document', await admin.db(database).collection('c').countDocuments({ _id: 99 }));
        await command(none, 'empty grants cannot read', { find: 'c', filter: {} });
        const listed = await read.cmd({ listDatabases: 1, nameOnly: true, $db: 'admin' });
        observe('database list excludes foreign', listed.databases?.some((db) => db.name === foreign) === false);
        const cursor = await read.cmd({ find: 'c', filter: {}, batchSize: 1, $db: database });
        assert.equal(cursor.ok, 1, JSON.stringify(cursor));
        assert.notEqual(cursor.cursor.id.toString(), '0');
        await command(other, 'other user cannot getMore', { getMore: cursor.cursor.id, collection: 'c', batchSize: 1 });
        const killed = await other.cmd({ killCursors: 'c', cursors: [cursor.cursor.id], $db: database });
        observe('other user cannot kill cursor', result(killed));
        await command(same, 'same user on another socket gets cursor', {
            getMore: cursor.cursor.id, collection: 'c', batchSize: 1,
        });
        const uid = crypto.createHash('sha256').update('isolation_read@admin').digest();
        await command(read, 'matching explicit session uid', { find: 'c', filter: {}, lsid: { ...lsid(1), uid: new Binary(uid) } });
        await command(read, 'foreign explicit session uid denied', {
            find: 'c', filter: {}, lsid: { ...lsid(2), uid: new Binary(Buffer.alloc(32, 0x77)) },
        });
        const partial = await read.cmd({
            saslStart: 1, mechanism: 'SCRAM-SHA-256',
            payload: new Binary(Buffer.from('n,,n=isolation_none,r=anothernonce')), $db: 'admin',
        });
        const nonce = bytes(partial.payload).toString().split(',')[0].slice(2);
        await command(read, 'failed second SCRAM proof', {
            saslContinue: 1, conversationId: partial.conversationId,
            payload: new Binary(Buffer.from(`c=biws,r=${nonce},p=${Buffer.alloc(32).toString('base64')}`)),
        }, 'admin');
        await command(read, 'failed conversation preserves original principal', { find: 'c', filter: {} });
        await command(read, 'failed conversation grants no write', { insert: 'c', documents: [{ _id: 98 }] });
        const nested = [{ $facet: { hidden: [{ $lookup: {
            from: 'system.users', localField: 'v', foreignField: 'v', as: 'joined',
        } }] } }];
        await command(read, 'nested protected lookup denied', { aggregate: 'c', pipeline: nested, cursor: {} });
        const union = [{ $unionWith: { coll: 'c', pipeline: [{ $match: {} }] } }];
        await command(read, 'nested same database union permitted', { aggregate: 'c', pipeline: union, cursor: {} });
        const changedRole = await read.cmd({ find: 'c', filter: {}, batchSize: 1, $db: database });
        await setRoles('isolation_read', [role('dbAdmin')]);
        await command(read, 'statistics privilege cannot continue data cursor', {
            getMore: changedRole.cursor.id, collection: 'c', batchSize: 1,
        });
        await setRoles('isolation_read', [role('read')]);
        const pending = await write.cmd({ find: 'c', filter: {}, batchSize: 1, $db: database });
        await setRoles('isolation_write', []);
        await command(write, 'revocation affects existing pooled socket', { insert: 'c', documents: [{ _id: 97 }] });
        await command(write, 'revocation affects open cursor', { getMore: pending.cursor.id, collection: 'c' });
        await setRoles('isolation_write', [role('readWrite')]);
        await command(write, 'explicit regrant takes effect', { insert: 'c', documents: [{ _id: 96 }] });
        await admin.db('admin').command({ dropUser: 'isolation_write' });
        await command(write, 'dropUser affects authenticated socket', { find: 'c', filter: {} });
        const hello = await admin.db('admin').command({ hello: 1 });
        if (hello.setName) await transactions(admin, port, role);
        const file = path.join(__dirname, hello.setName ? 'security-replicaset.json' : 'security.json');
        if (recording) {
            const build = await admin.db('admin').command({ buildInfo: 1 });
            fs.writeFileSync(file, JSON.stringify({ recordedAgainst: build.version, cases: output }, null, 2) + '\n');
            console.log(`recorded ${output.length} security observations`);
        } else {
            const expected = JSON.parse(fs.readFileSync(file));
            let matches = 0;
            let stricter = 0;
            for (let i = 0; i < output.length; i += 1) {
                const actual = output[i];
                const reference = expected.cases[i];
                assert.equal(actual.name, reference.name);
                if (process.argv.includes('--multiforadb-policy') && hello.setName &&
                    ['revocation prevents pending commit', 'revoked empty-read grant prevents pending commit'].includes(actual.name)) {
                    assert.deepEqual(reference.value, { ok: true });
                    assert.deepEqual(actual.value, { ok: false, code: 13 });
                    stricter += 1;
                } else if (process.argv.includes('--multiforadb-policy') && hello.setName &&
                    ['revoked commit left no document', 'commit without empty-read grant left no document'].includes(actual.name)) {
                    assert.equal(reference.value, 1);
                    assert.equal(actual.value, 0);
                    stricter += 1;
                } else {
                    assert.deepEqual(actual, reference, actual.name);
                    matches += 1;
                }
            }
            assert.equal(output.length, expected.cases.length);
            console.log(`${matches} reference matches, ${stricter} deliberate stricter outcomes\nAUTHORIZATION_SECURITY_OK`);
        }
    } finally {
        for (const raw of rawClients) raw.close();
        await admin.close();
    }
}

async function transactions(admin, port, role) {
    await admin.db('admin').command({ createUser: 'isolation_write', pwd: password, roles: [role('readWrite')] });
    const write = await connect(port, 'isolation_write');
    const same = await connect(port, 'isolation_write');
    const other = await connect(port, 'isolation_other');
    const session = lsid(3);
    const transaction = { lsid: session, txnNumber: Long.fromNumber(1), autocommit: false };
    await command(write, 'transaction starts for owner', {
        insert: 'c', documents: [{ _id: 80 }], ...transaction, startTransaction: true,
    });
    await command(other, 'another user cannot commit owner transaction', { commitTransaction: 1, ...transaction }, 'admin');
    await command(same, 'same user commits on another socket', { commitTransaction: 1, ...transaction }, 'admin');
    const revoked = { lsid: lsid(4), txnNumber: Long.fromNumber(1), autocommit: false };
    await command(write, 'transaction buffers before revocation', {
        insert: 'c', documents: [{ _id: 81 }], ...revoked, startTransaction: true,
    });
    await admin.db('admin').command({ updateUser: 'isolation_write', roles: [] });
    await command(write, 'revocation prevents pending commit', { commitTransaction: 1, ...revoked }, 'admin');
    observe('revoked commit left no document', await admin.db(database).collection('c').countDocuments({ _id: 81 }));
    await admin.db('admin').command({
        updateUser: 'isolation_partial', roles: [role('readWrite'), role('read', foreign)],
    });
    const partial = await connect(port, 'isolation_partial');
    const scope = { lsid: lsid(5), txnNumber: Long.fromNumber(1), autocommit: false };
    await command(partial, 'empty transaction read still needs its namespace grant', {
        find: 'c', filter: { _id: 999 }, ...scope, startTransaction: true,
    }, foreign);
    await command(partial, 'write following empty foreign read is buffered', {
        insert: 'c', documents: [{ _id: 82 }], ...scope,
    });
    await admin.db('admin').command({ updateUser: 'isolation_partial', roles: [role('readWrite')] });
    await command(partial, 'revoked empty-read grant prevents pending commit', {
        commitTransaction: 1, ...scope,
    }, 'admin');
    observe('commit without empty-read grant left no document',
        await admin.db(database).collection('c').countDocuments({ _id: 82 }));
}

main().catch((error) => { console.error(error.stack); process.exitCode = 1; });
