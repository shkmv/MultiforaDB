// Record a read-concern / write-concern / session-command corpus by asking a
// real mongod what the answer is.
//
// M4's row. `docs/M4_TRANSACTIONS_DESIGN_REVIEW.md` measured a standalone
// mongod 8.3.7 beside this server and found four places where this one accepts
// what that one refuses: `readConcern` and `writeConcern` are taken and
// ignored entirely, `startSession` and `refreshSessions` answer
// CommandNotFound where mongod answers them, and the two transaction commands
// did the same until the commit before this corpus.
//
// Two of those are the M2 class of lie rather than a missing feature. A client
// asking for `readConcern: {level: "snapshot"}` is told it got a snapshot; a
// client asking for `writeConcern: {w: 2}` is told two nodes acknowledged the
// write. There is one node, and there is no snapshot.
//
// Every case here is a raw command, because that is the layer these options
// live at -- the driver would rewrite or refuse several of them before they
// reached a server. The reply is recorded whole rather than projected: a
// standalone's replies to these commands carry no cluster time and no
// operation time, and both servers were checked to answer `insert`, `find`,
// `count`, `distinct`, `update` and `delete` with the same fields, so there is
// nothing here to mask but a session id.
//
//   node tests/spec/concerns/record.js --mongod-port 27098
//
// Options:
//   --mongod-port <n>  a running mongod to measure against (default 27099)
//   --only <name>      record just one source file
const fs = require('fs');
const path = require('path');
const DRIVER = path.join(__dirname, '..', '..', 'e2e', 'node_modules', 'mongodb');
const { MongoClient, Binary } = require(DRIVER);
const { EJSON, ObjectId } = require(path.join(DRIVER, 'lib', 'bson.js'));

const argv = process.argv.slice(2);
function opt(name, dflt) {
    const i = argv.indexOf('--' + name);
    if (i < 0) return dflt;
    const v = argv[i + 1];
    return v === undefined || v.startsWith('--') ? true : v;
}

const PORT = parseInt(opt('mongod-port', '27098'), 10);
const ONLY = opt('only', null);
const SRC_DIR = path.join(__dirname, 'sources');
const DB_NAME = 'concern-corpus';
const COLL = 'coll';
const SCHEMA_VERSION = '1.4';

/// A session id is the one unpredictable value these commands return, and an
/// ObjectId the one a document can pick up. Everything else -- a count, an
/// `ok`, a cursor over an authored collection -- is decided by the input.
function mask(value) {
    if (value instanceof ObjectId) return { $$type: 'objectId' };
    if (value instanceof Binary) return { $$type: 'binData' };
    if (Array.isArray(value)) return value.map(mask);
    if (value && typeof value === 'object' && value.constructor === Object) {
        const out = {};
        for (const [k, v] of Object.entries(value)) {
            // A snapshot read reports the timestamp it read at. Masked rather
            // than stripped, unlike the deployment fields below: *that* it
            // answers one is the concern's behaviour, and only the value is
            // unpredictable. Without this the corpus is irreproducible, which
            // is how it was found -- two recordings a second apart disagreed
            // on four cases and nothing else.
            out[k] = k === 'atClusterTime' ? { $$type: 'timestamp' } : mask(v);
        }
        return out;
    }
    return value;
}

/// What a deployment puts on every reply and a standalone puts on none:
/// `$clusterTime`, `operationTime`, `electionId`, `opTime`. The same four
/// `tests/spec/retryable/raw.js` strips, for the same reason and now for a
/// second one.
///
/// They carry a wall-clock timestamp, so recording them makes the corpus
/// *irreproducible* -- two consecutive recordings disagree on every case. They
/// are also not what this corpus is about: it asks what a read concern and a
/// write concern do, and a timestamp is what the deployment is. The unified
/// matcher treats `expectResult` as a root document, so leaving them out of the
/// expectation lets the real reply carry them and be matched anyway.
///
/// This is why the recorder used to refuse a replica set outright. It no longer
/// has to, and it no longer may: this server calls itself one.
const DEPLOYMENT_FIELDS = ['$clusterTime', 'operationTime', 'electionId', 'opTime'];

function strip_deployment(reply) {
    if (!reply || typeof reply !== 'object') return reply;
    const out = {};
    for (const [k, v] of Object.entries(reply)) {
        if (!DEPLOYMENT_FIELDS.includes(k)) out[k] = v;
    }
    return out;
}

/// A cursor reply is kept whole -- dropping `id` and `ns` would not weaken the
/// expectation, it would break it, since the matcher compares a nested
/// document key for key. Only a *live* cursor id is masked: it is a handle
/// this server has no reason to pick the same way, and the one case that
/// leaves a cursor open is about batching rather than about concerns.
function mask_cursor(reply) {
    if (!reply || typeof reply !== 'object' || !reply.cursor) return reply;
    const { cursor, ...rest } = reply;
    const id = Number(cursor.id) === 0 ? cursor.id : { $$type: 'long' };
    return { ...rest, cursor: { ...cursor, id } };
}

async function main() {
    const client = new MongoClient(`mongodb://127.0.0.1:${PORT}/?directConnection=true&retryWrites=false`,
        { serverSelectionTimeoutMS: 3000 });
    try {
        await client.connect();
    } catch (e) {
        console.error(`no mongod on :${PORT} -- start one first:\n` +
            `  mongod --port ${PORT} --dbpath <dir>\n${e.message}`);
        process.exit(2);
    }
    const build = await client.db('admin').command({ buildInfo: 1 });
    const hello = await client.db('admin').command({ hello: 1 });
    // Records against a *replica set* now, and refuses a standalone -- the
    // exact reverse of what it did until M4.5. This server advertises a replica
    // set, so a standalone's answers are no longer the ones it owes: three of
    // them differ, and the corpus was passing on them for the wrong reason.
    if (!hello.setName) {
        console.error(`:${PORT} is a standalone. This corpus records what a replica set answers,\n` +
            'because that is what this server now calls itself. Start one with\n' +
            `  mongod --port ${PORT} --replSet rs0 --dbpath <dir>   # then rs.initiate()`);
        process.exit(2);
    }
    console.log(`recording against mongod ${build.version}, replica set '${hello.setName}', on :${PORT}`);

    const sources = fs.readdirSync(SRC_DIR).filter((f) => f.endsWith('.json'))
        .filter((f) => !ONLY || f === ONLY || f === ONLY + '.json')
        .sort();
    for (const file of sources) {
        // Plain JSON, like the index corpus, and with the same cost: a source
        // cannot name a BSON type the JSON grammar has no syntax for. It bites
        // once here -- `afterClusterTime` takes a timestamp, so it is measured
        // in the design review and not in this corpus.
        const src = JSON.parse(fs.readFileSync(path.join(SRC_DIR, file), 'utf8'));
        const name = path.basename(file, '.json');
        const out = await record(client, src);
        fs.writeFileSync(path.join(__dirname, `${name}.json`), EJSON.stringify(out, { relaxed: false, indent: 2 }) + '\n');
        const errs = out.tests.filter((t) => t.operations.some((o) => o.expectError)).length;
        console.log(`  ${name}: ${out.tests.length} cases, ${errs} of them reaching an error`);
    }
    await client.close();
    console.log('RECORDED');
}

async function record(client, src) {
    const db = client.db(DB_NAME);
    const coll = db.collection(COLL);
    const tests = [];

    for (const c of src.cases) {
        // Dropped rather than emptied: a case may drop the collection itself,
        // and one may create an index the next must not inherit.
        await coll.drop().catch(() => {});
        if (src.documents.length) await coll.insertMany(structuredClone(src.documents));

        const operations = [];
        for (const op of c.ops) {
            const rec = {
                object: 'database0',
                name: 'runCommand',
                arguments: {
                    command: structuredClone(op.command),
                    commandName: Object.keys(op.command)[0],
                },
            };
            try {
                rec.expectResult = mask_cursor(mask(strip_deployment(await db.command(structuredClone(op.command)))));
            } catch (e) {
                // The code, not the message: mongod's write-concern messages
                // name the deployment shape ("when a host is not replicated"),
                // which is a sentence about mongod rather than about the rule.
                delete rec.expectResult;
                rec.expectError = { isError: true, errorCode: e.code };
                operations.push(rec);
                break; // a client would stop here too
            }
            operations.push(rec);
        }

        // The read that proves a refusal happened *before* the write, not
        // after it. Recorded for every case, not just the ones that refuse.
        const after = await coll.find({}, { sort: { _id: 1 } }).toArray().catch(() => []);
        tests.push({
            description: c.description,
            operations,
            outcome: [{ collectionName: COLL, databaseName: DB_NAME, documents: after.map(mask) }],
        });
    }
    await coll.drop().catch(() => {});

    return {
        description: 'concerns',
        schemaVersion: SCHEMA_VERSION,
        // Recorded, not authored. Regenerate with tests/spec/concerns/record.js.
        createEntities: [
            { client: { id: 'client0' } },
            { database: { id: 'database0', client: 'client0', databaseName: DB_NAME } },
            { collection: { id: 'collection0', database: 'database0', collectionName: COLL } },
        ],
        initialData: [{ collectionName: COLL, databaseName: DB_NAME, documents: src.documents }],
        tests,
    };
}

main().catch((e) => {
    console.error('RECORD_FAIL', e);
    process.exit(1);
});
