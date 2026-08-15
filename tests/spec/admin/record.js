// Record the admin/ops corpus by asking a real mongod what the answer is.
//
// M6's commands report *storage*, which is the one thing two engines cannot be
// expected to agree on: how many bytes a collection occupies is a fact about
// WiredTiger or about this server's slab, and comparing them means nothing. So
// this recorder masks those values by BSON type and keeps everything that does
// compare -- the field set, the field order's consequences, the counters,
// `dataSize` and `size` (which are the sum of the documents' own BSON sizes and
// came out byte-identical), every code and every sentence.
//
// Masking is not softening: a masked field still has to be *present* and of the
// right type, and the fields this server deliberately omits are asserted in
// dedicated cases instead, so the divergence is stated once rather than smeared
// over the suite. See README.md.
//
//   node tests/spec/admin/record.js --mongod-port 27099
//
// Options:
//   --mongod-port <n>  a running mongod to measure against (default 27099)
//   --only <name>      record just one source file
const fs = require('fs');
const path = require('path');
const DRIVER = path.join(__dirname, '..', '..', 'e2e', 'node_modules', 'mongodb');
const { MongoClient } = require(DRIVER);
const { EJSON, Long, Int32, Double, Timestamp, Binary } = require(path.join(DRIVER, 'lib', 'bson.js'));

const argv = process.argv.slice(2);
function opt(name, dflt) {
    const i = argv.indexOf('--' + name);
    if (i < 0) return dflt;
    const v = argv[i + 1];
    return v === undefined || v.startsWith('--') ? true : v;
}

const PORT = parseInt(opt('mongod-port', '27099'), 10);
const ONLY = opt('only', null);
const SRC_DIR = path.join(__dirname, 'sources');
const DB_NAME = 'admin-corpus';
const COLL = 'coll';
const MISSING = 'no_such_collection';
const SCHEMA_VERSION = '1.4';

/// Values that describe this deployment's storage rather than its behaviour.
/// Each is kept as a type assertion: the field must be there and be a number,
/// and what the number *is* belongs to the engine.
const STORAGE_NUMBERS = new Set([
    'storageSize', 'freeStorageSize', 'totalIndexSize', 'totalSize',
    'indexSize', 'indexFreeStorageSize', 'totalFreeStorageSize',
    'sizeOnDisk', 'totalSizeMb',
]);
/// Whole sub-documents whose contents are per-engine: index names are ours,
/// their byte counts are not.
const STORAGE_DOCS = new Set(['indexSizes', 'indexDetails']);
/// Envelope fields a root reply may carry; the runner lets a root document
/// have extra keys, so these are simply not asserted.
const VOLATILE = new Set(['operationTime', '$clusterTime']);
/// Fields that are neither behaviour nor storage: they change every run, but
/// they sit inside a *nested* document the runner matches exactly, so they are
/// asserted by type rather than dropped.
const PER_RUN = new Map([['localTime', 'date'], ['host', 'string']]);
/// mongod-only sections. `wiredTiger` names a storage engine this server does
/// not have; the filesystem pair is the deliberate omission the README explains
/// and one case in `dbstats.json` asserts.
const MONGOD_ONLY = new Set(['wiredTiger', 'fsUsedSize', 'fsTotalSize']);

function typeAlias(v) {
    if (v instanceof Long) return ['long', 'int'];
    if (v instanceof Int32) return ['int', 'long'];
    if (v instanceof Double) return ['double', 'int', 'long'];
    if (typeof v === 'number') return Number.isInteger(v) ? ['int', 'long', 'double'] : ['double'];
    if (typeof v === 'string') return 'string';
    if (typeof v === 'boolean') return 'bool';
    if (v instanceof Timestamp) return 'timestamp';
    if (v instanceof Binary) return 'binData';
    if (v instanceof Date) return 'date';
    if (Array.isArray(v)) return 'array';
    if (v && typeof v === 'object') return 'object';
    return 'null';
}

/// The expectation for one reply. `keepFs` is the one case that asserts the
/// filesystem fields mongod sends and this server does not.
function expectation(doc, keepFs) {
    const out = {};
    for (const [k, v] of Object.entries(doc)) {
        if (VOLATILE.has(k)) continue;
        if (MONGOD_ONLY.has(k) && !keepFs) continue;
        if (PER_RUN.has(k)) {
            out[k] = { $$type: PER_RUN.get(k) };
        } else if (STORAGE_NUMBERS.has(k) || MONGOD_ONLY.has(k)) {
            // Any numeric type: whether a scaled size divides exactly -- and so
            // whether it comes back an int or a double -- is a fact about the
            // engine's byte counts, which is the very thing being masked.
            out[k] = { $$type: ['int', 'long', 'double'] };
        } else if (STORAGE_DOCS.has(k)) {
            out[k] = { $$type: 'object' };
        } else if (Array.isArray(v)) {
            out[k] = v.map((e) => (e && typeof e === 'object' && !(e instanceof Date) ? expectation(e, keepFs) : e));
        } else if (v && typeof v === 'object' && v.constructor === Object) {
            out[k] = expectation(v, keepFs);
        } else {
            out[k] = v;
        }
    }
    return out;
}

async function main() {
    const client = new MongoClient(`mongodb://127.0.0.1:${PORT}/?directConnection=true`, { serverSelectionTimeoutMS: 3000 });
    try {
        await client.connect();
    } catch (e) {
        console.error(`no mongod on :${PORT} -- start one first:\n` +
            `  mongod --port ${PORT} --dbpath <dir>\n${e.message}`);
        process.exit(2);
    }
    const build = await client.db('admin').command({ buildInfo: 1 });
    console.log(`recording against mongod ${build.version} on :${PORT}`);

    const sources = fs.readdirSync(SRC_DIR).filter((f) => f.endsWith('.json'))
        .filter((f) => !ONLY || f === ONLY || f === ONLY + '.json')
        .sort();
    for (const file of sources) {
        // Plain JSON, for the reason tests/spec/indexes/record.js gives: EJSON's
        // wrapper namespace collides with the query operators these sources are
        // made of.
        const src = JSON.parse(fs.readFileSync(path.join(SRC_DIR, file), 'utf8'));
        const name = path.basename(file, '.json');
        const out = await record(client, name, src);
        fs.writeFileSync(path.join(__dirname, `${name}.json`), EJSON.stringify(out, { relaxed: false, indent: 2 }) + '\n');
        const errs = out.tests.filter((t) => t.operations.some((o) => o.expectError)).length;
        console.log(`  ${name}: ${out.tests.length} cases, ${errs} of them reaching an error`);
    }
    await client.close();
    console.log('RECORDED');
}

/// Which entity an operation runs against, and what the runner should call it.
function target(opName) {
    switch (opName) {
        case 'runCommand': return { object: 'database0', name: 'runCommand' };
        case 'runCommandOnAdmin': return { object: 'databaseAdmin', name: 'runCommand' };
        case 'runCommandOnCorpusDb': return { object: 'database0', name: 'runCommand' };
        case 'aggregateMissing': return { object: 'collectionMissing', name: 'aggregate' };
        default: return { object: 'collection0', name: opName };
    }
}

async function record(client, name, src) {
    const db = client.db(DB_NAME);
    const admin = client.db('admin');
    const coll = db.collection(COLL);
    // `listDatabases` is an admin command, so that file's plain `runCommand`
    // means the admin database. Everything else means the corpus's own.
    const onAdmin = name === 'listdatabases';
    const tests = [];

    for (const c of src.cases) {
        await coll.drop().catch(() => {});
        await db.collection(MISSING).drop().catch(() => {});
        if (src.documents.length) await coll.insertMany(structuredClone(src.documents));

        const operations = [];
        for (const op of c.ops) {
            const opName = op.name === 'runCommand' && onAdmin ? 'runCommandOnAdmin' : op.name;
            const t = target(opName);
            const rec = { object: t.object, name: t.name, arguments: structuredClone(op.arguments) };
            try {
                const raw = await invoke(client, db, admin, coll, opName, structuredClone(op.arguments));
                rec.expectResult = shape(raw, c.keep_filesystem_fields === true, name);
            } catch (e) {
                delete rec.expectResult;
                // The code *and* the sentence: unlike the index specs, none of
                // these messages embeds a rendering of the client's BSON, so
                // they are reproducible and worth asserting.
                rec.expectError = { isError: true, errorCode: e.code, errorContains: e.errmsg || e.message };
                operations.push(rec);
                break;
            }
            operations.push(rec);
        }

        tests.push({ description: c.description, operations });
    }
    await coll.drop().catch(() => {});

    return {
        description: name,
        schemaVersion: SCHEMA_VERSION,
        // Recorded, not authored. Regenerate with tests/spec/admin/record.js.
        createEntities: [
            { client: { id: 'client0' } },
            { database: { id: 'database0', client: 'client0', databaseName: DB_NAME } },
            { database: { id: 'databaseAdmin', client: 'client0', databaseName: 'admin' } },
            { collection: { id: 'collection0', database: 'database0', collectionName: COLL } },
            { collection: { id: 'collectionMissing', database: 'database0', collectionName: MISSING } },
        ],
        initialData: [{ collectionName: COLL, databaseName: DB_NAME, documents: src.documents }],
        tests,
    };
}

/// A reply, or a cursor's documents, reduced to what is comparable.
function shape(raw, keepFs, file) {
    // A driver result that is not a document -- `createIndex` answers a name --
    // is its own expectation.
    if (raw === null || typeof raw !== 'object') return raw;
    if (Array.isArray(raw)) return raw.map((d) => expectation(plainObject(d), keepFs));
    const doc = plainObject(raw);
    if (file === 'listdatabases' && Array.isArray(doc.databases)) {
        // mongod carries admin, config and local; this server has none of them,
        // so only the corpus's own database is comparable. Every case filters
        // to it already -- this drops the rest for the two that cannot.
        doc.databases = doc.databases.filter((d) => d.name === DB_NAME);
    }
    return expectation(doc, keepFs);
}

/// The driver hands back class instances; the expectation is a plain document.
function plainObject(v) {
    // Round-tripped through canonical EJSON so every value is a BSON class the
    // type alias above can name, rather than whatever the driver chose to hand
    // back.
    return EJSON.parse(EJSON.stringify(v, { relaxed: false }), { relaxed: false });
}

async function invoke(client, db, admin, coll, name, args) {
    switch (name) {
        case 'runCommand':
        case 'runCommandOnCorpusDb':
            return await db.command(args.command);
        case 'runCommandOnAdmin':
            return await admin.command(args.command);
        case 'aggregate':
            return await coll.aggregate(args.pipeline).toArray();
        case 'aggregateMissing':
            return await db.collection('no_such_collection').aggregate(args.pipeline).toArray();
        case 'createIndex': {
            const { keys, ...rest } = args;
            return await coll.createIndex(keys, rest);
        }
        case 'deleteMany': {
            const r = await coll.deleteMany(args.filter || {});
            return { deletedCount: r.deletedCount };
        }
        default:
            throw new Error(`record.js does not know the operation '${name}'`);
    }
}

main().catch((e) => {
    console.error('RECORD_FAIL', e);
    process.exit(1);
});
