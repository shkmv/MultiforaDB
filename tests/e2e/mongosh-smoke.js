// M6's gate: what a person doing ordinary things in `mongosh` sees.
//
//   mongosh --port 27020 --quiet --file tests/e2e/mongosh-smoke.js
//
// It is run by `mongosh` rather than the driver, deliberately. The shell is not
// a thin wrapper: `db.c.stats()` is an **aggregation** (`$collStats`) in
// mongosh 2.x, `db.stats()` is the `dbStats` command, and `show dbs` is
// `listDatabases` on `admin`. With only the commands implemented and not the
// stage, the first thing a person types after connecting still failed -- which
// is exactly the class of gap a driver-level suite does not see.
//
// Every expectation here is a *shape*: a field that must be present, a count
// that must be right, a call that must not throw. The numbers themselves belong
// to the storage engine and are compared against mongod in
// `tests/spec/admin/`.
const D = 'mongosh_smoke';
const t = db.getSiblingDB(D);

let pass = 0;
const failures = [];
function ok(label, f) {
    try {
        const r = f();
        if (r === false) throw new Error('returned false');
        pass += 1;
    } catch (e) {
        failures.push(`${label}: ${(e && e.message) || e}`);
    }
}

t.dropDatabase();
t.c.insertMany([{ _id: 1, n: 'a' }, { _id: 2, n: 'b' }, { _id: 3, n: 'c' }]);
t.c.createIndex({ n: 1 });

// Listing, which is what a session starts with.
ok('show dbs', () => db.adminCommand({ listDatabases: 1 }).databases.some((d) => d.name === D));
ok('show dbs (nameOnly)', () => {
    const entry = db.adminCommand({ listDatabases: 1, nameOnly: true }).databases[0];
    return Object.keys(entry).length === 1 && entry.name !== undefined;
});
ok('listDatabases filter', () => {
    const r = db.adminCommand({ listDatabases: 1, filter: { name: D } });
    return r.databases.length === 1 && r.databases[0].name === D;
});
ok('show collections', () => t.getCollectionNames().includes('c'));
ok('db.getCollectionInfos()', () => t.getCollectionInfos().some((c) => c.name === 'c'));

// Statistics: the database, then the collection through the stage.
ok('db.stats()', () => {
    // `collections` and `objects` are int64, so they arrive as Long and a
    // strict comparison against a number is false on both servers.
    const s = t.stats();
    return s.db === D && Number(s.collections) === 1 && Number(s.objects) === 3 && s.dataSize > 0;
});
ok('db.stats(1024)', () => Number(t.stats(1024).scaleFactor) === 1024);
ok('db.c.stats()', () => {
    const s = t.c.stats();
    return s.ns === `${D}.c` && s.count === 3 && s.nindexes === 2 && s.indexSizes._id_ !== undefined;
});
ok('db.c.stats({scale})', () => Number(t.c.stats({ scale: 1024 }).scaleFactor) === 1024);
ok('db.c.storageSize()', () => t.c.storageSize() >= 0);
ok('db.c.totalSize()', () => t.c.totalSize() > 0);
ok('db.c.dataSize()', () => t.c.dataSize() > 0);
ok('db.c.totalIndexSize()', () => t.c.totalIndexSize() > 0);
ok('collStats command', () => t.runCommand({ collStats: 'c' }).count === 3);
ok('$collStats stage', () => t.c.aggregate([{ $collStats: { count: {} } }]).toArray()[0].count === 3);
ok('$collStats agrees with the command', () => {
    const viaStage = t.c.aggregate([{ $collStats: { storageStats: {} } }]).toArray()[0].storageStats;
    const viaCommand = t.runCommand({ collStats: 'c' });
    return viaStage.count === viaCommand.count && viaStage.nindexes === viaCommand.nindexes;
});

// The rest of what a shell session touches.
ok('db.c.countDocuments()', () => t.c.countDocuments() === 3);
ok('db.c.estimatedDocumentCount()', () => t.c.estimatedDocumentCount() === 3);
ok('db.c.getIndexes()', () => t.c.getIndexes().map((i) => i.name).sort().join(',') === '_id_,n_1');
ok('db.c.findOne()', () => t.c.findOne({ _id: 1 }).n === 'a');
ok('db.serverStatus()', () => db.serverStatus().uptime >= 0);
ok('db.hostInfo()', () => db.hostInfo().system !== undefined);
ok('db.version()', () => typeof db.version() === 'string');
ok('db.c.explain-free read after write', () => {
    t.c.updateOne({ _id: 1 }, { $set: { n: 'z' } });
    return t.c.findOne({ _id: 1 }).n === 'z';
});

// The refusals a shell can reach, which must be refusals and not empty answers.
function refuses(label, code, f) {
    ok(label, () => {
        try { f(); } catch (e) { if (e.code === code) return true; throw new Error(`code ${e.code}, wanted ${code}`); }
        throw new Error('it succeeded');
    });
}
refuses('listDatabases off admin is Unauthorized', 13, () => t.runCommand({ listDatabases: 1 }));
refuses('a scale of zero is BadValue', 2, () => t.runCommand({ dbStats: 1, scale: 0 }));
refuses('$collStats anywhere but first', 40602, () => t.c.aggregate([{ $match: {} }, { $collStats: {} }]).toArray());
refuses('an empty collection name', 73, () => t.runCommand({ count: '' }));

t.dropDatabase();

print(`${pass}/${pass + failures.length} checks passed`);
for (const f of failures) print('FAILED: ' + f);
print(failures.length === 0 ? 'MONGOSH_SMOKE_OK' : 'MONGOSH_SMOKE_FAIL');
