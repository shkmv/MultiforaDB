// Record actual command results, not a guessed interpretation of role names.
// Authenticated standalone reference, used only on disposable databases:
//   AUTHZ_REFERENCE_URL=mongodb://... node tests/spec/authorization/record.js
const fs = require('node:fs');
const assert = require('node:assert/strict');
const path = require('node:path');
const { MongoClient } = require(path.join(__dirname, '..', '..', 'e2e', 'node_modules', 'mongodb'));
const corpus = require('./cases');
const password = 'local_authz_test';
const options = { serverSelectionTimeoutMS: 3000, timeoutMS: 10000 };

async function drop_user(admin, database, name) {
    try { await admin.db(database).command({ dropUser: name }); }
    catch (error) { if (error.code !== 11) throw error; }
}

async function fixture(admin) {
    for (const database of [corpus.db, corpus.other]) {
        await admin.db(database).dropDatabase();
        await admin.db(database).collection('c').insertMany([
            { _id: 1, v: 1 }, { _id: 2, v: 2 },
        ]);
        await admin.db(database).collection('c').createIndex({ v: 1 });
        await admin.db(database).collection('foreign').insertOne({ _id: 9, v: 1 });
        for (const name of ['temporary_gate', 'drop_target']) {
            await drop_user(admin, database, name);
        }
        await admin.db(database).command({ createUser: 'drop_target', pwd: password, roles: [] });
    }
}

async function outcome(client, test) {
    try {
        const reply = await client.db(test.db).command(test.command);
        // A nested write failure is not a command success for this gate.
        if (reply.writeErrors?.length) return { ok: false, code: reply.writeErrors[0].code };
        return { ok: true };
    } catch (error) {
        if (typeof error.code !== 'number') throw error;
        return { ok: false, code: error.code };
    }
}

async function main() {
    const verify = process.argv.includes('--verify');
    const url = process.env.AUTHZ_REFERENCE_URL || (verify && process.env.AUTHZ_URL);
    if (!url) throw new Error('AUTHZ_REFERENCE_URL must name an authenticated disposable mongod');
    const admin = await new MongoClient(url, options).connect();
    const output = { recordedAgainst: {}, rolePrivileges: [], cases: [] };
    const expected = verify
        ? JSON.parse(fs.readFileSync(path.join(__dirname, 'commands.json'))) : null;
    let checked = 0;
    const failures = [];
    try {
        const build = await admin.db('admin').command({ buildInfo: 1 });
        const hello = await admin.db('admin').command({ hello: 1 });
        output.recordedAgainst = {
            version: build.version, topology: hello.setName ? 'replicaset' : 'standalone',
        };
        for (const role of corpus.roles) {
            const name = `authz_${role}`;
            await drop_user(admin, 'admin', name);
            const grants = role === 'none'
                ? [] : [{ role, db: role === 'root' ? 'admin' : corpus.db }];
            await admin.db('admin').command({ createUser: name, pwd: password, roles: grants });
            if (role !== 'none' && !verify) {
                const info = await admin.db(role === 'root' ? 'admin' : corpus.db).command({
                    rolesInfo: role, showPrivileges: true, showBuiltinRoles: true,
                });
                output.rolePrivileges.push(...info.roles);
            }
            const userUrl = new URL(url);
            userUrl.username = name;
            userUrl.password = password;
            userUrl.searchParams.set('authSource', 'admin');
            const user = await new MongoClient(userUrl.toString(), options).connect();
            try {
                for (const test of corpus.cases()) {
                    await fixture(admin);
                    const actual = await outcome(user, test);
                    if (verify) {
                        const saved = expected.cases.find((item) =>
                            item.role === role && item.name === test.name);
                        assert.ok(saved, `missing expectation: ${role} ${test.name}`);
                        try { assert.deepEqual(actual, saved.expected); }
                        catch {
                            failures.push({ role, name: test.name, expected: saved.expected, actual });
                        }
                        checked += 1;
                    } else {
                        output.cases.push({ role, ...test, expected: actual });
                    }
                }
            } finally { await user.close(); }
            console.log(`${verify ? 'verified' : 'recorded'} ${role}`);
        }
        if (verify) {
            assert.equal(checked, expected.cases.length, 'every recorded case must run');
            for (const failure of failures) console.error(JSON.stringify(failure));
            console.log(`${checked - failures.length}/${checked} cases passed`);
            assert.equal(failures.length, 0, 'authorization matrix mismatches');
            console.log('AUTHORIZATION_OK');
        } else {
            fs.writeFileSync(
                path.join(__dirname, 'commands.json'), JSON.stringify(output, null, 2) + '\n',
            );
            console.log(`${output.cases.length} cases from mongod ${build.version}`);
        }
    } finally { await admin.close(); }
}

main().catch((error) => { console.error(error.stack); process.exitCode = 1; });
