// Record an aggregation corpus by asking a real mongod what the answer is.
//
// `mongodb/specifications` has no aggregation suite (see PLAN amendment A6), so
// M2.5 has to bring its own. The one thing a corpus we author must not do is
// encode our own bugs as expectations -- so the *inputs* are authored here and
// the *expectations* are measured, the same discipline that corrected three
// assumptions in M1's session work and every error code in M2.
//
//   1. author `sources/<name>.json`: documents, and a list of pipelines
//   2. run this against a real mongod
//   3. it writes `<name>.json` in the unified format, expectations filled in
//   4. `node tests/spec/run.js --suite-dir tests/spec/aggregate` runs it
//
// Generated files are committed: they are the corpus, and regenerating them is
// how a disagreement with mongod gets re-measured rather than argued about.
//
//   node tests/spec/aggregate/record.js --mongod-port 27099
//
// Options:
//   --mongod-port <n>  a running mongod to measure against (default 27099)
//   --only <name>      record just one source file
const fs = require('fs');
const path = require('path');
// The same pinned driver `run.js` uses, resolved the same way: there is one
// lockfile in this repo and it lives with the e2e suites.
const DRIVER = path.join(__dirname, '..', '..', 'e2e', 'node_modules', 'mongodb');
const { MongoClient } = require(DRIVER);
const { EJSON } = require(path.join(DRIVER, 'lib', 'bson.js'));

/// Extended JSON, decoded the way `run.js` decodes the file this writes --
/// **`relaxed: false`**, so `{"$numberLong": "..."}` stays a long instead of
/// becoming a JS double. Relaxed mode silently widened every typed operand here,
/// which made `$abs` of long-min answer instead of refusing.
function typed(v) {
    return EJSON.parse(JSON.stringify(v), { relaxed: false });
}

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
const DB_NAME = 'aggregate-corpus';

// The corpus is run against a server that reports 4.4.0, so a case whose answer
// depends on a later server would be recorded from mongod 8.x and then judged
// against a 4.4 answer. Pinned here rather than per file: every case in this
// corpus is expected to be version-independent, and one that is not should be
// left out rather than annotated.
const SCHEMA_VERSION = '1.4';

async function main() {
    if (!fs.existsSync(SRC_DIR)) {
        console.error(`missing ${SRC_DIR}`);
        process.exit(2);
    }
    // `directConnection` because the reference mongod is a single-node replica
    // set: without it the driver reads the set's advertised host and port and
    // dials 27017, which is not where this one is listening.
    // `promoteValues: false` keeps the BSON wrappers on the way back. Without
    // it the driver hands back a plain JS number, which carries no type, and
    // `EJSON.stringify` then guesses: an integral double past int32 range was
    // written into the corpus as a **`$numberLong`**, and `9223372036854776000`
    // is not a long -- it wrapped to negative when the runner replayed it. Three
    // recorded expectations were wrong that way before this line existed.
    const client = new MongoClient(`mongodb://127.0.0.1:${PORT}/?directConnection=true`, {
        serverSelectionTimeoutMS: 3000,
        promoteValues: false,
    });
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
    if (!sources.length) {
        console.error('no source files');
        process.exit(2);
    }

    for (const file of sources) {
        const src = JSON.parse(fs.readFileSync(path.join(SRC_DIR, file), 'utf8'));
        const name = path.basename(file, '.json');
        const out = await record(client, name, src);
        const target = path.join(__dirname, `${name}.json`);
        // `relaxed: false`, so a long in a result is written as a long and not as
        // the driver's `{low, high, unsigned}` object -- which is what plain
        // `JSON.stringify` would have made of it.
        fs.writeFileSync(target, EJSON.stringify(out, { relaxed: false, indent: 2 }) + '\n');
        const errs = out.tests.filter((t) => t.operations[0].expectError).length;
        console.log(`  ${name}: ${out.tests.length} cases, ${errs} of them errors`);
    }
    await client.close();
    console.log('RECORDED');
}

async function record(client, name, src) {
    const db = client.db(DB_NAME);
    const coll = db.collection('coll');
    const tests = [];
    // A source may name **other collections** beside `coll`, which `$unionWith`
    // and `$lookup` need: `"collections": {"o": [ ... ]}`. They are seeded before
    // every case and declared in `initialData`, so a replay sees them too.
    const others = Object.entries(src.collections || {});

    for (const c of src.cases) {
        await coll.drop().catch(() => {});
        // A case may bring its own documents *for the recording*, but the file it
        // writes carries only the file-level `initialData` the unified format
        // defines -- so a case that needs different documents must reach them
        // through its pipeline (a leading `$match` over a discriminator), not
        // through this. Kept because it makes a one-off measurement easy; not
        // used by any committed source for that reason.
        await coll.insertMany(typed(c.documents || src.documents));
        for (const [other, contents] of others) {
            await db.collection(other).drop().catch(() => {});
            if (contents.length > 0) await db.collection(other).insertMany(typed(contents));
        }

        // The source is authored in extended JSON, so `{"$numberInt": "7"}` in a
        // pipeline reaches mongod as an *int32* rather than as a document with a
        // funny key. It matters here because this corpus has cases whose answer
        // depends on the operand's width -- int32max + 1 is a long, and the same
        // arithmetic on doubles is not.
        //
        // The output keeps the source's extended JSON verbatim, so the file this
        // writes says what was authored, and `run.js` reconstructs the same
        // types when it replays it.
        const op = { object: 'collection0', name: 'aggregate', arguments: { pipeline: c.pipeline } };
        try {
            const got = await coll.aggregate(typed(c.pipeline)).toArray();
            op.expectResult = got;
        } catch (e) {
            // The code, not the message: message text is mongod's to change
            // between releases, and a corpus that pins it would fail for the
            // wrong reason. `isError` plus the code is what the unified format
            // asserts anyway.
            op.expectError = { isError: true, errorCode: e.code };
        }
        tests.push({ description: c.description, operations: [op] });
    }
    await coll.drop().catch(() => {});
    for (const [other] of others) await db.collection(other).drop().catch(() => {});

    return {
        description: name,
        schemaVersion: SCHEMA_VERSION,
        // Recorded, not authored. Regenerate with tests/spec/aggregate/record.js.
        createEntities: [
            { client: { id: 'client0' } },
            { database: { id: 'database0', client: 'client0', databaseName: DB_NAME } },
            { collection: { id: 'collection0', database: 'database0', collectionName: 'coll' } },
        ].concat(others.map(([other], i) => ({
            collection: { id: 'collection' + (i + 1), database: 'database0', collectionName: other },
        }))),
        initialData: [
            { collectionName: 'coll', databaseName: DB_NAME, documents: src.documents },
        ].concat(others.map(([other, contents]) => ({
            collectionName: other, databaseName: DB_NAME, documents: contents,
        }))),
        tests,
    };
}

main().catch((e) => {
    console.error('RECORD_FAIL', e);
    process.exit(1);
});
